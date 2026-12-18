# SPDX-License-Identifier: Apache-2.0
"""Scheduler shim: the only code that runs Slurm commands.

Modes: local (Slurm client on PATH or under SLURM_BIN), ssh (a login node from LOGIN_NODES answers within 10 s),
relay (no client and no ssh: read-only calls come from the newest logs/slurm_snapshot/, mutating calls become
lines of the commandNOW draft), mock (AUQ_SLURM_MODE=mock, the executables in mock_slurm/).
Mutating calls go through act(): a refusal (permission denial) is logged ACT-REFUSED and written to the commandNOW
draft for the human. There is no retry through another route.
move() sends one complete `scontrol update` (Partition + Account + QOS [+ Features without the memory tag]) and
reads the job back: a mismatch is MOVE-NOT-APPLIED (audit F9). cancel() checks id + name + state first.
"""
import glob
import os
import re
import shutil
import subprocess
import sys

from . import siteconf, util

FIELDS = ["id", "array_id", "task", "name", "account", "partition", "qos", "state", "reason", "cpus", "deps",
          "workdir", "features", "elapsed", "mem", "time_limit", "prio", "start", "node", "comment"]
FMT = "%i|%A|%K|%j|%a|%P|%q|%T|%r|%C|%E|%Z|%f|%M|%m|%l|%Q|%S|%N|%k"
SACCT_FIELDS = "JobID,JobName,State,ExitCode,AllocCPUS,Elapsed,Start,End,Account,Partition,Comment"
LIVE = ("PENDING", "RUNNING", "REQUEUE_HOLD", "CONFIGURING", "COMPLETING", "SUSPENDED", "RESIZING", "REQUEUED",
        "STAGE_OUT", "SIGNALING", "REQUEUE_FED")
RUNNING = ("RUNNING", "COMPLETING", "CONFIGURING", "STAGE_OUT", "SIGNALING")
DENIAL = re.compile(r"(?i)(permission denied|access denied|access/permission denied|not authorized|"
                    r"unauthorized|operation not permitted)")
MEM_TAG = re.compile(r"&?\(?MEM_SI?ZE:\w+\)?")


class SchedUnknown(util.AuqError):
    """No scheduler view (relay mode without a snapshot)."""


def strip_mem(features):
    f = MEM_TAG.sub("", features or "")
    f = f.strip("&")
    return "" if f in ("(null)",) else f


def parse_tag(comment):
    """'auq:p=proj;s=stage;v=v1;u=3;r=none;pr=5;b=9' -> dict (empty if not an auqjob tag)."""
    c = (comment or "").strip()
    i = c.find("auq:")
    if i < 0:
        return {}
    out = {}
    for kv in c[i + 4:].split(";"):
        k, _, v = kv.partition("=")
        if k:
            out[k.strip()] = v.strip()
    return out


def make_tag(**kw):
    return "auq:" + ";".join("%s=%s" % (k, v) for k, v in kw.items() if v not in (None, ""))


class Job(dict):
    """One squeue line (with -r: one array task)."""

    @property
    def assoc(self):
        return self["assoc"]

    @property
    def held(self):
        return self["state"] in ("PENDING", "REQUEUE_HOLD") and (
            self["prio"] == 0 or "Held" in self["reason"] or self["reason"] == "job_requeued_in_held_state")


def parse_squeue_line(line, site):
    p = line.rstrip("\n").split("|", len(FIELDS) - 1)
    if len(p) != len(FIELDS):
        return None
    j = Job(zip(FIELDS, p))
    try:
        j["cpus"] = int(j["cpus"] or 0)
    except ValueError:
        j["cpus"] = 0
    j["prio"] = int(j["prio"]) if j["prio"].isdigit() else -1
    acct = j["account"]
    if site.get("SQUEUE_ACCOUNT", "assoc") != "assoc":
        acct = acct.split("@")[0]
    if site.get("SQUEUE_ACCOUNT", "assoc") == "share":
        # Euler maps -A <share> to '<class>/<share>' (normal/es_x, bigmem/es_x): key the job by the share
        acct = acct.rsplit("/", 1)[-1]
    # PARTITION_MODE=auto (e.g. ETH Euler): the partition follows the wall time, the share belongs to the account
    j["assoc"] = siteconf.assoc_key(acct, "" if site.partition_auto() else j["partition"], j["qos"])
    j["tag"] = parse_tag(j["comment"])
    j["workdir"] = os.path.realpath(j["workdir"]) if j["workdir"] else ""
    if j["comment"] == "(null)":
        j["comment"] = ""
    return j


class Result(object):
    def __init__(self, rc, out="", err="", relayed=False, refused=False, dry=False):
        self.rc, self.out, self.err, self.relayed, self.refused, self.dry = rc, out, err, relayed, refused, dry

    @property
    def ok(self):
        return self.rc == 0 and not self.relayed and not self.refused

    def __repr__(self):
        return "Result(rc=%r relayed=%r refused=%r out=%r err=%r)" % (self.rc, self.relayed, self.refused,
                                                                       self.out[-200:], self.err[-200:])


class Shim(object):
    def __init__(self, site=None, project_dir=None, mode=None, dry_run=False, to_cmdnow=False, log=None,
                 draft=None, host=None):
        self.site = site or siteconf.load()
        self.project_dir = project_dir
        self.dry_run = dry_run
        self.to_cmdnow = to_cmdnow
        self.log = log or util.EventLog(None)
        self._draft = draft
        self.host = host
        self.mode, self.mode_why = (mode, "given") if mode else self.detect()
        self._qos = {}
        self.calls = []

    # ------------------------------------------------------------------------------------------ mode
    def detect(self):
        forced = os.environ.get("AUQ_SLURM_MODE") or self.site.get("SLURM_MODE")
        if forced:
            return forced, "AUQ_SLURM_MODE/SLURM_MODE=%s" % forced
        if self.local_bin("squeue"):
            return "local", "squeue found at %s" % self.local_bin("squeue")
        if not self.site.list("LOGIN_NODES"):
            return "relay", "no Slurm client here and no LOGIN_NODES in site.conf"
        cache = os.path.join(util.auq_home(), "mode_cache.json")
        c = util.read_json(cache, {}) or {}
        if c.get("host") == util.hostname() and util.now() - c.get("ts", 0) < 600:
            self.host = c.get("login")
            return c["mode"], c["why"] + " (cached %.0f s ago)" % (util.now() - c["ts"])
        mode, why = self._probe()
        try:
            util.write_json(cache, {"host": util.hostname(), "ts": util.now(), "mode": mode, "why": why,
                                    "login": self.host})
        except OSError:
            pass
        return mode, why

    def _probe(self):
        for h in self.site.list("LOGIN_NODES"):
            try:
                p = subprocess.run(["ssh"] + self.site.get("SSH_OPTS", "").split() + [h, "true"],
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10)
                if p.returncode == 0:
                    self.host = h
                    return "ssh", "ssh %s works" % h
            except (OSError, subprocess.TimeoutExpired):
                continue
        return "relay", "no Slurm client here and no login node reachable by ssh"

    def local_bin(self, name):
        sb = self.site.get("SLURM_BIN")
        if sb and os.access(os.path.join(sb, name), os.X_OK):
            return os.path.join(sb, name)
        return shutil.which(name)

    def mock_dir(self):
        return os.environ.get("AUQ_MOCK_DIR") or util.MOCK_DIR

    def argv(self, name, args):
        if self.mode == "mock":
            return [sys.executable, os.path.join(self.mock_dir(), name)] + list(args)
        if self.mode == "local":
            return [self.local_bin(name) or name] + list(args)
        if self.mode == "ssh":
            host = self.host or (self.site.list("LOGIN_NODES") or [""])[0]
            sb = self.site.get("SLURM_BIN")
            remote = ""
            if self.project_dir:
                remote += "cd %s && " % util.shell_join([self.project_dir])
            if sb:
                remote += "PATH=%s:$PATH " % util.shell_join([sb])
            remote += util.shell_join([name] + list(args))
            return ["ssh"] + self.site.get("SSH_OPTS", "").split() + [host, remote]
        raise SchedUnknown("relay mode: no Slurm here")

    def _exec(self, argv, env=None, timeout=120, cwd=None):
        self.calls.append(argv)
        try:
            p = subprocess.run(argv, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True,
                               env=env, timeout=timeout, cwd=cwd or self.project_dir or None)
            return p.returncode, p.stdout, p.stderr
        except subprocess.TimeoutExpired:
            return 124, "", "timeout after %d s: %s" % (timeout, util.shell_join(argv[:6]))
        except OSError as e:
            return 127, "", str(e)

    # ------------------------------------------------------------------------------------------ read-only
    def ro(self, name, args, timeout=120):
        """Read-only call (squeue/sacct/scontrol show/sacctmgr show). Relay mode raises SchedUnknown."""
        if self.mode == "relay":
            raise SchedUnknown("relay mode: no live %s (use the newest snapshot)" % name)
        return self._exec(self.argv(name, args), timeout=timeout)

    def now(self):
        if self.mode == "mock":
            st = util.read_json(os.environ.get("AUQ_MOCK_STATE", ""), {})
            if st.get("now"):
                return float(st["now"])
        return util.now()

    def snapshot_dir(self):
        return os.path.join(self.project_dir or util.auq_home(), "logs", "slurm_snapshot")

    def newest_snapshot(self, kind="squeue"):
        fs = sorted(glob.glob(os.path.join(self.snapshot_dir(), "*.%s.tsv" % kind)))
        if not fs and self.project_dir:
            fs = sorted(glob.glob(os.path.join(util.auq_home(), "logs", "slurm_snapshot", "*.%s.tsv" % kind)))
        return fs[-1] if fs else None

    def squeue(self, jobs=None, user=True):
        """[Job] with one line per array task. self.sched_age = None (live) or snapshot age in s."""
        self.sched_age = None
        if self.mode == "relay":
            snap = self.newest_snapshot("squeue")
            if not snap:
                raise SchedUnknown("relay mode and no snapshot in %s: run `auqjob snapshot` on a login node "
                                   "(every commandNOW ends with one)" % self.snapshot_dir())
            self.sched_age = util.file_age(snap)
            with open(snap) as f:
                lines = [ln for ln in f if not ln.startswith("#")]
        else:
            args = ["-h", "-r", "-o", FMT]
            if user:
                args += ["-u", os.environ.get("USER", "")] if os.environ.get("USER") else []
            if jobs:
                args += ["-j", ",".join(str(j) for j in jobs)]
            rc, out, err = self.ro("squeue", args)
            if rc != 0:
                if jobs and "Invalid job id" in err:
                    return []
                raise util.AuqError("squeue failed (rc %d): %s" % (rc, err.strip()[-300:]))
            lines = out.splitlines()
        res = []
        for ln in lines:
            j = parse_squeue_line(ln, self.site)
            if j is not None and (not jobs or j["id"] in [str(x) for x in jobs] or j["array_id"] in [str(x) for x in jobs]):
                res.append(j)
        return res

    def sacct(self, jobs=None, since="now-7days"):
        """{job key: {JobID, JobName, State, ExitCode, ...}} (relay: newest snapshot)."""
        fields = SACCT_FIELDS.split(",")
        if self.mode == "relay":
            snap = self.newest_snapshot("sacct")
            if not snap:
                return {}
            with open(snap) as f:
                lines = [ln for ln in f if not ln.startswith("#")]
        else:
            args = ["-n", "-P", "-X", "-o", SACCT_FIELDS]
            if jobs:
                args += ["-j", ",".join(str(j) for j in jobs)]
            else:
                args += ["-S", since]
            rc, out, err = self.ro("sacct", args)
            if rc != 0:
                return {}
            lines = out.splitlines()
        res = {}
        for ln in lines:
            p = ln.rstrip("\n").split("|", len(fields) - 1)
            if len(p) != len(fields):
                continue
            d = dict(zip(fields, p))
            d["State"] = d["State"].split()[0] if d["State"] else ""
            res[d["JobID"]] = d
        return res

    def assoc_qos(self, assoc, extra=None):
        """QoS for an association: QOS_<assoc> (site/guard conf), the '^qos' part, else sacctmgr (cached)."""
        for src in (extra or {}, self.site.values):
            if src.get("QOS_%s" % assoc):
                return src["QOS_%s" % assoc]
        if "^" in assoc:
            return assoc.split("^", 1)[1]
        if assoc in self._qos:
            return self._qos[assoc]
        q = "normal"
        try:
            rc, out, _ = self.ro("sacctmgr", ["-nP", "show", "assoc", "user=%s" % os.environ.get("USER", ""),
                                              "account=%s" % assoc, "format=qos"])
            qs = sorted({x for x in out.replace("\n", ",").split(",") if x})
            if rc == 0 and qs:
                q = "normal" if "normal" in qs else qs[0]
        except SchedUnknown:
            pass
        self._qos[assoc] = q
        return q

    # ------------------------------------------------------------------------------------------ mutating
    def draft(self):
        if self._draft is None:
            from . import cmdnow
            self._draft = cmdnow.Draft(self.project_dir or util.auq_home())
        return self._draft

    def act(self, name, args, relay_cmd=None, why="", env=None):
        """A call that changes something. Dry run: print. Relay/--to-cmdnow: commandNOW draft. Refusal: logged
        ACT-REFUSED + draft; never retried through another route."""
        line = relay_cmd or util.shell_join([name] + list(args))
        if self.dry_run:
            print("   [dry-run] %s" % util.shell_join([name] + list(args)))
            return Result(0, dry=True)
        if self.mode == "relay" or self.to_cmdnow:
            self.draft().add(line, why=why or "relayed (%s)" % ("--to-cmdnow" if self.to_cmdnow else "no Slurm here"))
            self.log("INFO", "ACT-RELAYED", cmd=line, why=why)
            print("-> commandNOW draft: %s" % line)
            return Result(None, relayed=True)
        rc, out, err = self._exec(self.argv(name, args), env=env)
        if rc != 0 and DENIAL.search(err + out):
            self.draft().add(line, why="REFUSED here (%s): the human decides" % err.strip()[-120:])
            self.log("WARN", "ACT-REFUSED", cmd=line, err=err.strip()[-200:])
            print("REFUSED: %s\n  -> written to the commandNOW draft for the human; not retried another way" % line)
            return Result(rc, out, err, refused=True)
        return Result(rc, out, err)

    def hold(self, job_id, why=""):
        return self.act("scontrol", ["hold", str(job_id)], "auqjob hold %s" % job_id, why)

    def release(self, job_id, why=""):
        return self.act("scontrol", ["release", str(job_id)], "auqjob release %s" % job_id, why)

    def requeuehold(self, job_id, why=""):
        return self.act("scontrol", ["requeuehold", str(job_id)], "auqjob requeuehold %s" % job_id, why)

    def move(self, job, assoc, why="", qos=None, extra=None):
        """Move a pending job to an association with one complete update, then read it back.
        Returns True (applied), False (MOVE-NOT-APPLIED or error) or None (relayed/dry run)."""
        acct, part, _ = siteconf.assoc_triple(assoc, self.site)
        qos = qos or self.assoc_qos(assoc, extra)
        base = assoc.split("^")[0]
        sc_acct = base if self.site.get("SCONTROL_ACCOUNT", "assoc") == "assoc" else acct
        # PARTITION_MODE=auto (ETH Euler): Slurm derives the QOS from the account and refuses QOS updates
        set_qos = not self.site.partition_auto()
        args = ["update", "JobId=%s" % job["id"]] + (["Partition=%s" % part] if part else []) + \
            ["Account=%s" % sc_acct] + (["QOS=%s" % qos] if set_qos else [])
        if part and part != job.get("partition") and MEM_TAG.search(job.get("features") or ""):
            args.append("Features=%s" % strip_mem(job["features"]))
        r = self.act("scontrol", args, "auqjob move %s %s" % (job["id"], assoc), why)
        if r.dry or r.relayed:
            return None
        if r.rc != 0:
            self.log("WARN", "MOVE-FAILED", id=job["id"], to=assoc, err=(r.err or r.out).strip()[-200:])
            return False
        got = self.squeue(jobs=[job["id"]])
        got = [g for g in got if g["id"] == str(job["id"])]
        if not got:
            self.log("WARN", "MOVE-NOT-APPLIED", id=job["id"], to=assoc, got="gone")
            return False
        g = got[0]
        if not (siteconf.assoc_matches(base, g["assoc"]) and (not part or g["partition"] == part) and
                (not set_qos or g["qos"] == qos)):
            self.log("WARN", "MOVE-NOT-APPLIED", id=job["id"], to=assoc,
                     got="%s|%s|%s" % (g["assoc"], g["partition"], g["qos"]))
            return False
        job.update(assoc=g["assoc"], partition=g["partition"], qos=g["qos"], features=g["features"])
        return True

    def cancel(self, job_id, name, states=("PENDING", "RUNNING"), why=""):
        """scancel only if the queue shows this id with this name in one of `states`. Returns 'cancelled',
        'skip', 'relayed', 'refused' or 'failed'."""
        if self.mode == "relay" or self.to_cmdnow:
            self.act("scancel", [str(job_id)], "auqjob cancel %s --name %s --states %s" % (
                job_id, util.shell_join([name]), ",".join(short_state(s) for s in states)), why)
            return "relayed"
        got = [g for g in self.squeue(jobs=[job_id]) if g["id"] == str(job_id) or
               (g["array_id"] == str(job_id) and "_" not in str(job_id))]
        if not got:
            print("skip %s (not in the queue)" % job_id)
            return "skip"
        bad = [g for g in got if g["name"] != name or g["state"] not in states]
        if bad:
            g = bad[0]
            print("skip %s (queue name %r state %s, expected %r in %s)" % (job_id, g["name"], g["state"], name,
                                                                          ",".join(states)))
            self.log("INFO", "CANCEL-SKIP", id=job_id, name=g["name"], state=g["state"], expected=name)
            return "skip"
        r = self.act("scancel", [str(job_id)], "auqjob cancel %s --name %s" % (job_id, util.shell_join([name])), why)
        if r.dry:
            return "dry-run"
        if r.refused:
            return "refused"
        if r.rc != 0:
            print("scancel %s failed: %s" % (job_id, r.err.strip()))
            return "failed"
        print("cancelled %s (%s)" % (job_id, name))
        self.log("INFO", "ACT", act="cancel", id=job_id, name=name, why=why)
        return "cancelled"

    def sbatch(self, args, scrub=(), extra_env=None):
        """Submit with the environment scrubbed (F18). Returns Result; .job_id set when the output is numeric."""
        if self.dry_run:
            print("   [dry-run] %s" % util.shell_join(["sbatch"] + list(args)))
            r = Result(0, dry=True)
            r.job_id = None
            return r
        env = dict(os.environ)
        for k in scrub:
            env.pop(k, None)
        env.update(extra_env or {})
        if self.mode == "ssh":
            argv = self.argv("env", [x for k in scrub for x in ("-u", k)] + ["sbatch"] + list(args))
        else:
            argv = self.argv("sbatch", args)
        rc, out, err = self._exec(argv, env=env)
        r = Result(rc, out, err)
        m = re.match(r"^\s*(\d+)(;\S+)?\s*$", out.strip().splitlines()[-1] if out.strip() else "")
        r.job_id = m.group(1) if (rc == 0 and m) else None
        if rc != 0 and DENIAL.search(err + out):
            r.refused = True
        return r


def short_state(s):
    return {"PENDING": "PD", "RUNNING": "R"}.get(s, s)


def long_state(s):
    return {"PD": "PENDING", "R": "RUNNING", "CG": "COMPLETING", "S": "SUSPENDED"}.get(s.upper(), s.upper())
