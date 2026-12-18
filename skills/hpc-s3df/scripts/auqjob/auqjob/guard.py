# SPDX-License-Identifier: Apache-2.0
"""auqjob guard: a per-user core cap inside shared Slurm accounts, with a virtual queue of held jobs.

Every INTERVAL s (`guard run`, started from the user's login shell with setsid nohup) one cycle:
 1. config: guard.conf + overrides.d/*.conf, parsed and VALIDATED; a bad file is rejected (CONFIG-REJECTED) and the
    last good config stays in force (audit F14);
 2. squeue -r (array tasks expanded) -> managed jobs = auq: comment tag (from `auqjob submit`) or workdir in
    MANAGED_DIRS (legacy); IGNORE_PREFIXES are neither counted nor touched; everything else of the user counts;
 3. new pending managed jobs are held (the virtual queue);
 4. released-but-pending jobs by reason class: wait-ok (Dependency, BeginTime, JobArrayTaskLimit, Priority, Resources:
    not stale; Dependency/BeginTime/JobArrayTaskLimit are not counted as committed cores, F1/F2), blocked
    (Assoc*/QOS* limits, BadConstraints, ReqNodeNotAvail: re-hold + avoid that association for that job 1 h), dead
    (DependencyNeverSatisfied: reported, never released);
 5. over a cap: re-hold released jobs, then requeue+hold running jobs tagged restart=rerun|resume; restart=none is
    NEVER requeued (OVERCAP-PROTECTED, F4);
 6. release the ready queue in order first (overrides) -> prio (tag) -> age, into the first association with room of
    its route (PREFER_<name prefix> legacy override, PREFER_RESTART_<class>, PREFER_default, ASSOCS); restart=none
    never goes to an association whose PREEMPT_MODE is cancel|requeue. Moves only via shim.move() with read-back
    (MOVE-NOT-APPLIED -> no release, F9). Sub-budgets BUDGET_<project>=<assoc>:<cores> are separate pools (F20).
Files in $AUQ_GUARD_DIR (default $AUQ_HOME/guard): guard.conf, overrides.d/, state.json (guard-owned), guard.log
(key=value, rotated daily, never overwritten), heartbeat, status.json (the interface for launchers: `guard status
--json`), ALERT, guard.pid, STOP. Legacy core_cap.conf keys are read as they are (CAP_PCT, NIGHT_*, PCT_<assoc>,
BASE_<assoc> incl. 'N until <date> <time> then M', ASSOCS, PREFER_<prefix>, MANAGED_DIRS, IGNORE_PREFIXES,
TRAJ_SHARE, INTERVAL) so that a cut-over can reuse the live file.
"""
import glob
import json
import math
import os
import re
import signal
import subprocess
import sys
import time

from . import siteconf, util
from .slurm import Shim, RUNNING

WAIT_OK = ("Dependency", "BeginTime", "JobArrayTaskLimit", "Priority", "Resources", "None", "")
NOT_COMMITTED = ("Dependency", "BeginTime", "JobArrayTaskLimit")
BLOCKED = re.compile(r"^(Assoc\w*Limit|QOS\w*Limit|BadConstraints|ReqNodeNotAvail|InvalidAccount|InvalidQOS|"
                     r"AccountNotAllowed|QOSNotAllowed|PartitionTimeLimit|PartitionNodeLimit|"
                     r"AssocGrp\w*|AssocMax\w*|QOSGrp\w*|QOSMax\w*)")
DEAD = ("DependencyNeverSatisfied",)
LIST_KEYS = ("FIRST", "KEEP", "CLEAR_AVOID")
KNOWN = re.compile(r"^(ASSOCS|CAP_PCT|NIGHT_PCT|NIGHT_START|NIGHT_END|INTERVAL|MANAGED|MANAGED_DIRS|"
                   r"IGNORE_PREFIXES|TRAJ_SHARE|TRAJ_NAME|FIRST_FILE|KEEP_FILE|STALE_S|BLOCKED_GRACE_S|AVOID_S|"
                   r"FULL_S|REQUEUE_OVERCAP|ROUTE_NONE_TO_PREEMPT|MAX_RELEASE|ALERT_FAILS|WAIT_OK_EXTRA|"
                   r"(PCT|BASE|CAP|PREFER|PREFER_RESTART|BUDGET|CLASS_SHARE|PREEMPT_MODE|QOS|RESTART|PRIO)_.+)$")


def guard_dir():
    return os.environ.get("AUQ_GUARD_DIR") or os.path.join(util.auq_home(), "guard")


def conf_file(gdir=None):
    return os.environ.get("AUQ_GUARD_CONF") or os.path.join(gdir or guard_dir(), "guard.conf")


# ------------------------------------------------------------------------------------------------ config
class Config(dict):
    """Merged, validated guard config. Lists: FIRST, KEEP, CLEAR_AVOID (from overrides.d drop-ins + legacy files)."""

    def f(self, k, d):
        try:
            return float(self.get(k, d))
        except (TypeError, ValueError):
            return d

    def i(self, k, d):
        return int(self.f(k, d))

    def list(self, k):
        return (self.get(k) or "").split()


def read_config(gdir=None, path=None):
    """(Config, errors, warnings, sources). Never raises on content."""
    gdir = gdir or guard_dir()
    path = path or conf_file(gdir)
    errors, warnings, sources = [], [], []
    c = Config()
    for k in LIST_KEYS:
        c[k] = []
    files = []
    if os.path.isfile(path):
        files.append(path)
    else:
        errors.append("no guard config %s (copy templates/guard.conf.example)" % path)
    files += sorted(glob.glob(os.path.join(gdir, "overrides.d", "*.conf")))
    for fp in files:
        try:
            with open(fp) as fh:
                text = fh.read()
        except OSError as e:
            errors.append("%s: %s" % (fp, e))
            continue
        sources.append(fp)
        for n, raw in enumerate(text.splitlines(), 1):
            ln = util.strip_comment(raw)
            if not ln:
                continue
            if "=" not in ln:
                errors.append("%s:%d: not KEY=VALUE: %r" % (fp, n, raw.strip()))
                continue
            k, v = [x.strip() for x in ln.split("=", 1)]
            if k in LIST_KEYS:
                c[k].append(v)
            else:
                c[k] = v
    for key, lk in (("FIRST_FILE", "FIRST"), ("KEEP_FILE", "KEEP")):
        if c.get(key):
            try:
                with open(c[key]) as fh:
                    c[lk] += [ln.strip() for ln in fh if ln.strip() and not ln.startswith("#")]
            except OSError as e:
                warnings.append("%s: %s" % (key, e))
    errors += validate(c, warnings)
    return c, errors, warnings, sources


def parse_base(v, now):
    """'3200' or '3200 until 2026-11-17 06:00 then 960' -> int (or raises ValueError)."""
    v = v.strip()
    m = re.match(r"^(\d+)\s+until\s+(\S+ \S+)\s+then\s+(\d+)$", v)
    if m:
        t = time.mktime(time.strptime(m.group(2), "%Y-%m-%d %H:%M"))
        return int(m.group(1)) if now < t else int(m.group(3))
    if re.match(r"^\d+$", v):
        return int(v)
    raise ValueError("BASE value %r: use <cores> or '<cores> until YYYY-MM-DD HH:MM then <cores>'" % v)


def validate(c, warnings):
    errs = []
    assocs = c.list("ASSOCS")
    if not assocs:
        errs.append("ASSOCS is empty")

    def num(k, lo, hi):
        if k in c:
            try:
                x = float(c[k])
                if not lo <= x <= hi:
                    errs.append("%s=%s outside [%g, %g]" % (k, c[k], lo, hi))
            except ValueError:
                errs.append("%s=%s is not a number" % (k, c[k]))
    for k in ("CAP_PCT", "NIGHT_PCT"):
        num(k, 0, 100)
    for k in ("NIGHT_START", "NIGHT_END"):
        num(k, 0, 24)
    num("INTERVAL", 1, 86400)
    num("TRAJ_SHARE", 0, 1)
    if c.get("MANAGED", "both") not in ("tag", "dirs", "both"):
        errs.append("MANAGED=%s: use tag|dirs|both" % c.get("MANAGED"))
    for k, v in list(c.items()):
        if k in LIST_KEYS:
            continue
        if not KNOWN.match(k):
            warnings.append("unknown key %s (ignored)" % k)
            continue
        if k.startswith("PCT_"):
            num(k, 0, 100)
            if k[4:] not in assocs:
                errs.append("%s: %s is not in ASSOCS" % (k, k[4:]))
        elif k.startswith("BASE_"):
            try:
                parse_base(v, time.time())
            except ValueError as e:
                errs.append("%s: %s" % (k, e))
        elif k.startswith("CAP_") and k != "CAP_PCT":
            if not re.match(r"^\d+$", v):
                errs.append("%s=%s: cores must be an integer" % (k, v))
        elif k.startswith("PREFER_"):
            bad = [a for a in v.split() if a not in assocs]
            if bad:
                errs.append("%s: %s not in ASSOCS" % (k, " ".join(bad)))
        elif k.startswith("BUDGET_"):
            for tok in v.split():
                a, _, n = tok.rpartition(":")
                if a not in assocs or not n.isdigit():
                    errs.append("%s: %r must be <assoc in ASSOCS>:<cores>" % (k, tok))
        elif k.startswith("CLASS_SHARE_"):
            num(k, 0, 1)
        elif k.startswith("PREEMPT_MODE_"):
            if v.lower() not in siteconf.VALID_PREEMPT:
                errs.append("%s=%s: use %s" % (k, v, "|".join(siteconf.VALID_PREEMPT)))
        elif k.startswith("RESTART_"):
            if v not in ("none", "resume", "rerun"):
                errs.append("%s=%s: use none|resume|rerun" % (k, v))
        elif k.startswith("PRIO_"):
            if not re.match(r"^-?\d+$", v):
                errs.append("%s=%s: integer" % (k, v))
    for v in c.get("KEEP", []):
        p = v.split()
        if len(p) >= 2 and (p[1] != "until" or len(p) < 4):
            errs.append("KEEP=%s: use '<id>' or '<id> until <file> <text>'" % v)
    return errs


class Ctx(object):
    """Guard context: directory, site, shim, log, last good config."""

    def __init__(self, gdir=None, site=None, dry=False, shim=None, echo=False, conf=None, shadow=False):
        """shadow=True: read the config of `gdir`, act on nothing (shim dry run), but keep state, log and heartbeat
        in <gdir>/shadow/ so a whole day of decisions can be compared with a running guard (cut-over plan)."""
        self.conf_dir = gdir or guard_dir()
        self.shadow = shadow
        self.dir = os.path.join(self.conf_dir, "shadow") if shadow else self.conf_dir
        self.conf_path = conf or (conf_file(self.conf_dir) if shadow else None)
        self.site = site or siteconf.load()
        self.dry = dry
        self.log = GuardLog(os.path.join(self.dir, "guard.log"), dry=dry, echo=echo)
        self.shim = shim or Shim(self.site, None, dry_run=dry or shadow, log=self.log)
        if shadow:
            self.shim.dry_run = True
        if shim is not None:
            self.shim.log = self.log
        self.good = None
        self.good_sig = None
        self.limits = {}

    def path(self, *p):
        return os.path.join(self.dir, *p)

    def config(self):
        c, errs, warns, srcs = read_config(self.conf_dir, self.conf_path)
        sig = json.dumps([sorted((k, str(v)) for k, v in c.items())], sort_keys=True)
        if errs:
            last = self.good
            if last is None and os.path.isfile(self.path("last_good.json")):
                last = Config(util.read_json(self.path("last_good.json"), {}))
            if sig != getattr(self, "_rejected_sig", None):
                self.log("WARN", "CONFIG-REJECTED", err="; ".join(errs)[:900],
                         keeping="last-good" if last else "nothing (no releases, no requeues)")
                self._rejected_sig = sig
            return last, errs, warns
        if sig != self.good_sig:
            if self.good_sig is not None:
                self.log("INFO", "config-accepted", files=len(srcs), warnings="; ".join(warns)[:300] or None)
            self.good_sig = sig
            if not self.dry:
                util.ensure_dir(self.dir)
                util.write_json(self.path("last_good.json"), dict(c))
        self.good = c
        self._rejected_sig = None
        return c, [], warns


class GuardLog(util.EventLog):
    """key=value guard log, rotated daily to guard.log.<YYYY-MM-DD> (never overwritten, F21)."""

    def __call__(self, level, event, **kw):
        if not self.dry and self.path and os.path.isfile(self.path):
            day = time.strftime("%Y-%m-%d", time.localtime(os.stat(self.path).st_mtime))
            if day != time.strftime("%Y-%m-%d", time.localtime(util.now())):
                os.replace(self.path, util.archive_name("%s.%s" % (self.path, day)))
        return util.EventLog.__call__(self, level, event, **kw)


# ------------------------------------------------------------------------------------------------ helpers
def pct_now(c, a, now):
    if c.get("PCT_%s" % a):
        return float(c["PCT_%s" % a])
    h = time.localtime(now).tm_hour
    s, e = c.i("NIGHT_START", 20), c.i("NIGHT_END", 7)
    night = (h >= s or h < e) if s > e else (s <= h < e)
    return float(c.get("NIGHT_PCT" if night else "CAP_PCT", c.get("CAP_PCT", 30)))


def preempt_mode(ctx, c, a):
    v = c.get("PREEMPT_MODE_%s" % a) or c.get("PREEMPT_MODE_%s" % a.split("^")[0])
    return (v or ctx.site.preempt_mode(a)).lower()


def assoc_limit(ctx, c, a, now):
    if c.get("BASE_%s" % a):
        return parse_base(c["BASE_%s" % a], now)
    if a in ctx.limits:
        return ctx.limits[a]
    lim = None
    try:
        rc, out, _ = ctx.shim.ro("scontrol", ["show", "assoc_mgr", "accounts=%s" % a.split("^")[0], "flags=assoc"])
        acc = False
        for ln in out.splitlines():
            if "ClusterName=" in ln:
                acc = bool(re.search(r"UserName=(\s|$)", ln))
            m = re.search(r"GrpTRES=cpu=(\d+)\(", ln)
            if acc and m:
                lim = int(m.group(1))
                break
    except util.AuqError:
        pass
    # F22 (24 Nov 2026): one empty `scontrol show assoc_mgr` answer was read as limit 0 -> cap 0 -> every running job of
    # the account requeued (a 24 h CASPT2 and a 4 h RASSI restarted from scratch). A failed lookup is never cached and
    # never means 0: the last limit read is kept in limits_last_good.json; with none, the caller leaves the pool alone.
    lg = ctx.path("limits_last_good.json")
    if lim is None:
        last = (util.read_json(lg, {}) or {}).get(a)
        ctx.log("WARN", "limit-lookup-empty", assoc=a, fallback=last if last else "none: no releases, no requeues there")
        return last or None
    ctx.limits[a] = lim
    if not ctx.dry:
        known = util.read_json(lg, {}) or {}
        if known.get(a) != lim:
            known[a] = lim
            util.write_json(lg, known)
    return lim


def prefix_match(c, kind, name):
    keys = sorted((k[len(kind) + 1:] for k in c if k.startswith(kind + "_") and k != kind + "_default"
                   and not k.startswith("PREFER_RESTART_") and name.startswith(k[len(kind) + 1:])), key=len, reverse=True)
    return keys[0] if keys else None


def keep_active(line):
    p = line.split()
    if len(p) >= 4 and p[1] == "until":
        try:
            with open(p[2], errors="ignore") as f:
                return " ".join(p[3:]) not in f.read()
        except OSError:
            return True
    return True


def reason_class(reason, extra_ok=()):
    """dead | wait-ok | blocked | other. extra_ok = guard.conf WAIT_OK_EXTRA: reason prefixes that are a normal wait on
    this site (Euler: 'ReqNodeNotAvail, UnavailableNodes:...' while a job just queues), never re-held or avoided."""
    r = (reason or "").strip()
    if r in DEAD:
        return "dead"
    if r in WAIT_OK or any(r.startswith(x) for x in extra_ok):
        return "wait-ok"
    if BLOCKED.match(r):
        return "blocked"
    return "other"


def classify(c, j):
    """Fill j['managed'], j['restart'], j['prio'], j['project'], j['route_key'] from the tag or legacy config."""
    tag = j.get("tag") or {}
    managed_mode = c.get("MANAGED", "both")
    dirs = [os.path.realpath(d) for d in c.list("MANAGED_DIRS")]
    by_tag = bool(tag) and tag.get("g") != "0"
    by_dir = bool(j["workdir"]) and any(j["workdir"] == d or j["workdir"].startswith(d + os.sep) for d in dirs)
    j["managed"] = (by_tag and managed_mode in ("tag", "both")) or (by_dir and managed_mode in ("dirs", "both"))
    j["project"] = tag.get("p") or next((os.path.basename(d) for d in dirs if j["workdir"].startswith(d)), "")
    if tag.get("r"):
        j["restart"] = tag["r"]
    else:
        k = prefix_match(c, "RESTART", j["name"])
        j["restart"] = c["RESTART_%s" % k] if k else "none"        # untagged: assume the safe class
    try:
        j["jprio"] = int(tag["pr"]) if tag.get("pr") else int(c.get("PRIO_%s" % prefix_match(c, "PRIO", j["name"]), 5))
    except (TypeError, ValueError):
        j["jprio"] = 5
    j["legacy"] = not by_tag


def ignored(c, name):
    pre = tuple(c.list("IGNORE_PREFIXES"))
    return bool(pre) and name.startswith(pre)


def job_num(j):
    m = re.match(r"^(\d+)(?:_(\d+))?", j["id"])
    return (int(m.group(1)), int(m.group(2) or -1)) if m else (0, 0)


# ------------------------------------------------------------------------------------------------ one cycle
def load_state(ctx):
    st = util.read_json(ctx.path("state.json"), None) or {}
    for k in ("released", "avoid", "requeued", "full", "dead"):
        st.setdefault(k, {})
    return st


def cycle(ctx, explain=None):
    """One guard cycle. Returns a report dict; writes state/heartbeat/status unless ctx.dry."""
    now = ctx.shim.now()
    c, errs, warns = ctx.config()
    trace = {}

    def why(jid, msg):
        if explain is None or jid == explain or jid.split("_")[0] == explain:
            trace.setdefault(jid, []).append(msg)

    if c is None:
        rep = {"ts": util.iso(), "ok": False, "config_errors": errs, "pools": {}, "queue": 0, "ready": 0}
        if not ctx.dry:
            beat(ctx, rep)
        raise util.AuqError("no valid guard config: %s" % "; ".join(errs))
    st = load_state(ctx)
    for k, sec in (("avoid", c.f("AVOID_S", 3600)), ("full", c.f("FULL_S", 1800)), ("requeued", 900)):
        st[k] = {i: t for i, t in st[k].items() if now - t < sec}
    for v in c.get("CLEAR_AVOID", []):
        tok = v.split()[0] if v.split() else "*"
        n0 = len(st["avoid"])
        st["avoid"] = {} if tok in ("*", "all") else {k: t for k, t in st["avoid"].items() if k.split("|")[0] != tok}
        st["full"] = {} if tok in ("*", "all") else st["full"]
        if n0 != len(st["avoid"]):
            ctx.log("INFO", "ACT", act="clear-avoid", id=tok, removed=n0 - len(st["avoid"]))
    assocs = c.list("ASSOCS")
    alljobs = ctx.shim.squeue()
    js = []
    for j in alljobs:
        if ignored(c, j["name"]):
            continue
        classify(c, j)
        js.append(j)
    pend = {j["id"]: j for j in js if j["state"] in ("PENDING", "REQUEUE_HOLD")}
    # pools: main per association; BUDGET_<project> pools (project, assoc)
    budgets = {}
    for k, v in c.items():
        if k.startswith("BUDGET_"):
            for tok in v.split():
                a, _, n = tok.rpartition(":")
                budgets[(k[7:], a)] = int(n)

    def canon(a):
        return next((x for x in assocs if siteconf.assoc_matches(x, a)), a)

    def pool_of(j, a=None):
        a = canon(a or j["assoc"])
        return (j["project"], a) if (j["project"], a) in budgets else ("", a)

    cap = {}
    for a in assocs:
        if c.get("CAP_%s" % a):
            cap[("", a)] = int(c["CAP_%s" % a])
        else:
            lim = assoc_limit(ctx, c, a, now)
            if not lim:      # unknown limit (F22): not a pool this cycle -> nothing released or requeued there
                continue
            cap[("", a)] = int(math.floor(lim * pct_now(c, a, now) / 100.0))
    cap.update(budgets)
    # released bookkeeping
    st["released"] = {i: t for i, t in st["released"].items() if i in pend and not pend[i].held}
    blocked_grace = c.f("BLOCKED_GRACE_S", 120)
    stale_s = c.f("STALE_S", 900)
    for i, t in list(st["released"].items()):
        j = pend[i]
        rc = reason_class(j["reason"], c.list("WAIT_OK_EXTRA"))
        age = now - t
        why(i, "released %.0f s ago, pending reason %s (%s)" % (age, j["reason"], rc))
        if rc == "wait-ok":
            continue
        if rc == "dead":
            if i not in st["dead"]:
                ctx.log("WARN", "dead", id=i, name=j["name"], deps=j["deps"], action="audit: cancel or rewire")
            st["dead"][i] = now
            continue
        ca = canon(j["assoc"])
        if rc == "blocked" and re.match(r"^Assoc(Grp|Max)\w*Limit", j["reason"]) and age > blocked_grace:
            if ca not in st["full"]:
                ctx.log("WARN", "assoc-full", assoc=ca, reason=j["reason"], pause_s=int(c.f("FULL_S", 1800)))
            st["full"][ca] = now
        if (rc == "blocked" and age > blocked_grace) or (rc == "other" and age > stale_s) or ca in st["full"]:
            ctx.shim.hold(i, why="blocked")
            ctx.log("WARN", "avoid", id=i, name=j["name"], assoc=ca, reason=j["reason"],
                    hours=round(c.f("AVOID_S", 3600) / 3600.0, 2))
            st["avoid"]["%s|%s" % (i, ca)] = now
            del st["released"][i]
            j["prio"], j["reason"] = 0, "JobHeldUser"
            why(i, "re-held, %s avoided for this job" % j["assoc"])
    # usage
    run, comm, cls_use = {}, {}, {}
    for p in cap:
        run[p] = comm[p] = 0
    for j in js:
        p = pool_of(j)
        if p not in cap:
            continue
        if j["state"] in RUNNING and j["id"] not in st["requeued"]:
            run[p] += j["cpus"]
            cls_use[(p, j["jprio"])] = cls_use.get((p, j["jprio"]), 0) + j["cpus"]
            if c.get("TRAJ_NAME") and j["name"].startswith(c["TRAJ_NAME"]):
                cls_use[(p, "traj")] = cls_use.get((p, "traj"), 0) + j["cpus"]
        elif j["id"] in st["released"] and reason_class(j["reason"], c.list("WAIT_OK_EXTRA")) != "dead" and \
                j["reason"] not in NOT_COMMITTED:
            comm[p] += j["cpus"]
            cls_use[(p, j["jprio"])] = cls_use.get((p, j["jprio"]), 0) + j["cpus"]
    first = [v.split()[0] for v in c.get("FIRST", []) if v.split()]
    keep = {v.split()[0] for v in c.get("KEEP", []) if v.split() and keep_active(v)}
    held_q = [j for j in js if j["managed"] and j.held and j["state"] in ("PENDING", "REQUEUE_HOLD")]
    queue = sorted([j for j in held_q if j["id"] not in keep and j["array_id"] not in keep],
                   key=lambda j: (first.index(j["id"]) if j["id"] in first else
                                  (first.index(j["array_id"]) if j["array_id"] in first else len(first)),
                                  j["jprio"], job_num(j)))
    for j in held_q:
        if j["id"] in keep or j["array_id"] in keep:
            why(j["id"], "keep-held (overrides.d KEEP)")
    ready, dead_q = [], []
    for j in queue:
        if "failed" in j["deps"] or j["reason"] in DEAD:
            dead_q.append(j)
            if j["id"] not in st["dead"]:
                ctx.log("WARN", "dead", id=j["id"], name=j["name"], deps=j["deps"], action="audit: cancel or rewire")
            st["dead"][j["id"]] = now
            why(j["id"], "dependency can never be satisfied: not released (audit DEP-DEAD)")
        elif "unfulfilled" in j["deps"]:
            why(j["id"], "waits for dependency %s" % j["deps"])
        else:
            ready.append(j)
    acts = []
    # 1 new pending managed jobs -> virtual queue
    new = [j["id"] for j in js if j["managed"] and j["state"] == "PENDING" and not j.held
           and j["id"] not in st["released"] and j["reason"] != "JobHeldAdmin"]
    for k in range(0, len(new), 200):
        ctx.shim.hold(",".join(new[k:k + 200]), why="virtual queue")
    if new:
        ctx.log("INFO", "ACT", act="hold", n=len(new), ids=",".join(new[:20]) + (",..." if len(new) > 20 else ""),
                reason="new-pending")
        acts.append(("hold", new))
    # 2 over the cap: re-hold released, then requeue restartable running jobs; never restart=none
    requeue_ok = c.get("REQUEUE_OVERCAP", "yes").lower() not in ("no", "0", "false")
    for p in sorted(cap):
        over = run[p] + comm[p] - cap[p]
        if over <= 0:
            continue
        for i in sorted([i for i in st["released"] if pool_of(pend[i]) == p], key=lambda i: -st["released"][i]):
            if over <= 0:
                break
            ctx.shim.hold(i, why="over cap")
            over -= pend[i]["cpus"]
            comm[p] -= pend[i]["cpus"]
            del st["released"][i]
            ctx.log("INFO", "ACT", act="hold", id=i, reason="over-cap", pool=pool_name(p))
        if over <= 0:
            continue
        runm = [j for j in js if j["managed"] and pool_of(j) == p and j["state"] == "RUNNING"
                and j["id"] not in st["requeued"]]
        cand = [j for j in runm if j["restart"] in ("rerun", "resume")] if requeue_ok else []
        protected = [j for j in runm if j["restart"] == "none"]
        cand.sort(key=lambda j: (0 if j["restart"] == "rerun" else 1, -j["jprio"], util.elapsed_seconds(j["elapsed"])))
        for j in cand:
            if over <= 0:
                break
            if j.get("legacy"):
                ctx.shim.act("scontrol", ["update", "JobId=%s" % j["id"], "Requeue=1"], why="legacy requeue flag")
            r = ctx.shim.requeuehold(j["id"], why="over cap")
            ctx.log("INFO" if (r.ok or r.dry) else "WARN", "ACT", act="requeue", id=j["id"], name=j["name"],
                    pool=pool_name(p), restart=j["restart"], ok=r.ok or r.dry, err=(r.err or "").strip()[-160:] or None)
            st["requeued"][j["id"]] = now
            over -= j["cpus"]
            run[p] -= j["cpus"]
        if over > 0:
            if protected:
                ctx.log("WARN", "OVERCAP-PROTECTED", pool=pool_name(p), over=over, protected=len(protected),
                        ids=",".join(j["id"] for j in protected[:10]), note="restart=none jobs are never requeued")
            else:
                ctx.log("WARN", "overcap-unmanaged", pool=pool_name(p), over=over,
                        note="unmanaged jobs of this user run there")
    # 3 release while it fits
    nrel = 0
    maxrel = c.i("MAX_RELEASE", 10 ** 6)
    allow_none_preempt = c.get("ROUTE_NONE_TO_PREEMPT", "no").lower() in ("yes", "1", "true")
    share_traj = c.f("TRAJ_SHARE", 1.0)
    traj_name = c.get("TRAJ_NAME", "")
    for j in ready:
        if nrel >= maxrel:
            why(j["id"], "MAX_RELEASE reached this cycle")
            break
        route, rsrc = route_for(c, j, assocs)
        if j["project"] and any(pp == j["project"] for pp, _ in budgets):
            bas = [a for pp, a in budgets if pp == j["project"]]
            route = [a for a in route if a in bas] or bas
            rsrc += "+budget"
        done = False
        for a in route:
            p = pool_of(j, a)
            pm = preempt_mode(ctx, c, a)
            if j["restart"] == "none" and pm in ("cancel", "requeue"):
                if not allow_none_preempt:
                    why(j["id"], "%s: skipped, PREEMPT_MODE=%s and restart=none" % (a, pm))
                    continue
                ctx.log("WARN", "override", what="ROUTE_NONE_TO_PREEMPT", id=j["id"], to=a)
            if "%s|%s" % (j["id"], a) in st["avoid"]:
                why(j["id"], "%s: avoided for this job (blocked earlier)" % a)
                continue
            if a in st["full"]:
                why(j["id"], "%s: Slurm reported the account full recently" % a)
                continue
            if p not in cap or run[p] + comm[p] + j["cpus"] > cap[p]:
                why(j["id"], "%s: no room (%d+%d+%d > %d)" % (pool_name(p), run.get(p, 0), comm.get(p, 0), j["cpus"],
                                                             cap.get(p, 0)))
                continue
            sh = c.get("CLASS_SHARE_%d" % j["jprio"])
            if sh is not None and cls_use.get((p, j["jprio"]), 0) + j["cpus"] > float(sh) * cap[p]:
                why(j["id"], "%s: class prio %d share %s full" % (a, j["jprio"], sh))
                continue
            if traj_name and j["name"].startswith(traj_name) and share_traj < 1 and \
                    cls_use.get((p, "traj"), 0) + j["cpus"] > share_traj * cap[p]:
                why(j["id"], "%s: TRAJ_SHARE %.2f full" % (a, share_traj))
                continue
            if not siteconf.assoc_matches(a, j["assoc"]):
                ok = ctx.shim.move(j, a, why="route", qos=c.get("QOS_%s" % a), extra=c)
                if ok is False:
                    st["avoid"]["%s|%s" % (j["id"], a)] = now
                    why(j["id"], "%s: move not applied (read-back failed): not released, avoided 1 h" % a)
                    continue
            r = ctx.shim.release(j["id"], why="fits")
            if not (r.ok or r.dry):
                ctx.log("WARN", "release-failed", id=j["id"], err=(r.err or "").strip()[-160:])
                why(j["id"], "release failed: %s" % (r.err or "").strip())
                break
            comm[p] += j["cpus"]
            cls_use[(p, j["jprio"])] = cls_use.get((p, j["jprio"]), 0) + j["cpus"]
            if traj_name and j["name"].startswith(traj_name):
                cls_use[(p, "traj")] = cls_use.get((p, "traj"), 0) + j["cpus"]
            st["released"][j["id"]] = now
            nrel += 1
            ctx.log("INFO", "ACT", act="release", id=j["id"], name=j["name"], to=a, cls="pr%d" % j["jprio"],
                    restart=j["restart"], route=rsrc, cpus=j["cpus"])
            why(j["id"], "released to %s (route %s)" % (a, rsrc))
            done = True
            break
        if not done:
            why(j["id"], "stays in the virtual queue")
    # first-overrides that are no longer in the queue: retire their drop-ins (never from a dry run or a shadow)
    if not ctx.dry and not ctx.shadow:
        live_ids = {j["id"] for j in alljobs} | {j["array_id"] for j in alljobs}
        for fp in glob.glob(ctx.path("overrides.d", "first_*.conf")) + glob.glob(ctx.path("overrides.d", "clear_avoid_*.conf")):
            if os.path.basename(fp).startswith("clear_avoid_"):
                os.replace(fp, util.archive_name(fp[:-5] + ".applied"))
                continue
            jid = os.path.basename(fp)[6:-5]
            q = [j for j in alljobs if j["id"] == jid or j["array_id"] == jid]
            if jid not in live_ids or (q and all(x["state"] in RUNNING for x in q)):
                os.replace(fp, util.archive_name(fp[:-5] + ".done"))
    pools = {}
    for p in sorted(cap):
        pools[pool_name(p)] = {"assoc": p[1], "project": p[0] or None, "run": run[p], "committed": comm[p],
                               "cap": cap[p], "free": cap[p] - run[p] - comm[p],
                               "pct": pct_now(c, p[1], now) if not p[0] else None,
                               "preempt": preempt_mode(ctx, c, p[1])}
        ctx.log("INFO", "cycle", assoc=pool_name(p), run=run[p], committed=comm[p], cap=cap[p], queue=len(queue),
                ready=len(ready))
    rep = {"ts": util.iso(), "epoch": now, "ok": True, "pools": pools, "queue": len(queue), "ready": len(ready),
           "released": len(st["released"]), "released_now": nrel, "held_new": len(new), "keep": sorted(keep),
           "first": first, "dead": sorted(j["id"] for j in dead_q), "avoid": sorted(st["avoid"]),
           "config_errors": errs, "config_warnings": warns, "trace": trace,
           "queue_by_project": count_by(queue, "project")}
    if not ctx.dry:
        util.write_json(ctx.path("state.json"), st)
        beat(ctx, rep)
    return rep


def count_by(jobs, key):
    d = {}
    for j in jobs:
        d[j.get(key) or "-"] = d.get(j.get(key) or "-", 0) + j["cpus"]
    return d


def route_for(c, j, assocs):
    k = prefix_match(c, "PREFER", j["name"])
    if k:
        return c["PREFER_%s" % k].split(), "prefer-name:%s" % k
    if c.get("PREFER_RESTART_%s" % j["restart"]):
        return c["PREFER_RESTART_%s" % j["restart"]].split(), "prefer-restart:%s" % j["restart"]
    if c.get("PREFER_default"):
        return c["PREFER_default"].split(), "prefer-default"
    return list(assocs), "assocs"


def pool_name(p):
    return ("%s:%s" % (p[0], p[1])) if p[0] else p[1]


def beat(ctx, rep):
    util.ensure_dir(ctx.dir)
    util.atomic_write(ctx.path("heartbeat"), "%s %s %d\n" % (util.iso(), util.hostname(), os.getpid()))
    util.write_json(ctx.path("status.json"), rep)


# ------------------------------------------------------------------------------------------------ health / loop
def health(gdir=None):
    gdir = gdir or guard_dir()
    hb = os.path.join(gdir, "heartbeat")
    c, _, _, _ = read_config(gdir)
    interval = c.f("INTERVAL", 120) if c else 120
    age = None
    node = "?"
    if os.path.isfile(hb):
        age = time.time() - os.stat(hb).st_mtime
        try:
            with open(hb) as f:
                node = (f.read().split() + ["?", "?"])[1]
        except OSError:
            pass
    alert = os.path.isfile(os.path.join(gdir, "ALERT"))
    alive = age is not None and age < 3 * interval and not alert
    if age is None:
        why = "missing (never started in %s)" % gdir
    elif alert:
        why = "ALERT present (%s)" % os.path.join(gdir, "ALERT")
    elif not alive:
        why = "%.0f s old (> 3 x INTERVAL %g s)" % (age, interval)
    else:
        why = "%.0f s old on %s" % (age, node)
    return {"alive": alive, "age_s": age, "alert": alert, "node": node, "interval": interval, "why": why, "dir": gdir}


def code_mtime():
    return max(os.stat(f).st_mtime for f in glob.glob(os.path.join(util.PKG_DIR, "*.py")))


def selftest_reload(ctx):
    """One dry-run cycle of the code now on disk, in a subprocess (what a reload would run)."""
    argv = [sys.executable, util.BIN, "guard", "once", "--dry-run", "--quiet"]
    try:
        p = subprocess.run(argv, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, universal_newlines=True,
                           timeout=600)
    except subprocess.TimeoutExpired:
        return False, "self-test timed out"
    out = p.stdout.strip().splitlines()
    return p.returncode == 0, (out[-1] if out else "rc %d" % p.returncode)


def run_loop(ctx, max_cycles=None, force=False):
    util.ensure_dir(ctx.dir)
    pidf = ctx.path("guard.pid")
    h = health(ctx.dir)
    if h["alive"] and not force and not os.environ.get("AUQ_GUARD_REEXEC"):
        raise util.AuqError("a guard is already running (heartbeat %s). `auqjob guard stop` first, or --force" % h["why"])
    stopf = ctx.path("STOP")
    if os.path.exists(stopf):
        os.remove(stopf)
    util.atomic_write(pidf, "%d %s\n" % (os.getpid(), util.hostname()))
    stopping = {"v": False}

    def on_term(*_):
        stopping["v"] = True
    signal.signal(signal.SIGTERM, on_term)
    signal.signal(signal.SIGINT, on_term)
    ctx.log("INFO", "guard-started", host=util.hostname(), pid=os.getpid(), version=__import__("auqjob").__version__,
            dir=ctx.dir)
    code0 = code_mtime()
    refused = None
    fails = 0
    n = 0
    while not stopping["v"]:
        m = code_mtime()
        if m != code0 and m != refused:
            ok, msg = selftest_reload(ctx)
            if ok:
                ctx.log("INFO", "reload", note="code changed, self-test passed")
                os.environ["AUQ_GUARD_REEXEC"] = "1"
                os.execv(sys.executable, [sys.executable, util.BIN, "guard", "run"] +
                         (["--shadow"] if ctx.shadow else []) +
                         (["--max-cycles", str(max_cycles - n)] if max_cycles else []))
            refused = m
            ctx.log("WARN", "reload-refused", err=msg[-300:], note="the running version continues")
        try:
            cycle(ctx)
            if fails >= c_alert(ctx):
                ctx.log("INFO", "recovered", fails=fails)
            fails = 0
            if os.path.exists(ctx.path("ALERT")):
                os.remove(ctx.path("ALERT"))
        except Exception as e:                                   # noqa: BLE001 - the loop must survive
            fails += 1
            ctx.log("ERROR", "cycle-failed", err=str(e)[-400:], fails=fails)
            if fails == c_alert(ctx):
                ctx.log("ALERT", "caps-not-enforced", fails=fails, err=str(e)[-200:])
                util.atomic_write(ctx.path("ALERT"), "%s cycles failing: %s\n" % (util.iso(), e))
        n += 1
        if max_cycles and n >= max_cycles:
            break
        good = ctx.good or {}
        interval = float(good.get("INTERVAL", 120)) if good else 120.0
        t_end = time.time() + interval
        while time.time() < t_end and not stopping["v"]:
            if os.path.exists(stopf):
                stopping["v"] = True
                break
            time.sleep(min(1.0, max(0.05, t_end - time.time())))
    ctx.log("INFO", "guard-stopped", host=util.hostname(), pid=os.getpid(), note="held jobs stay held")
    for f in (pidf, stopf):
        if os.path.exists(f):
            os.remove(f)


def c_alert(ctx):
    try:
        return int((ctx.good or {}).get("ALERT_FAILS", 3))
    except ValueError:
        return 3


def start(gdir=None, force=False, wait_s=30, shadow=False):
    """Start `guard run` detached from this shell (new session; output only in guard.log), then wait for the
    first heartbeat. For commandNOW scripts: `auqjob guard start` returns, `guard run` would block."""
    gdir = gdir or guard_dir()
    sdir = os.path.join(gdir, "shadow") if shadow else gdir
    util.ensure_dir(sdir)
    h = health(sdir) if not shadow else {"alive": os.path.exists(os.path.join(sdir, "heartbeat")) and
                                         time.time() - os.stat(os.path.join(sdir, "heartbeat")).st_mtime < 600,
                                         "why": "shadow"}
    if h["alive"] and not force:
        return "guard%s already running (heartbeat %s)" % (" shadow" if shadow else "", h["why"])
    hb = os.path.join(sdir, "heartbeat")
    t0 = time.time()
    argv = [sys.executable, util.BIN, "guard", "run", "--quiet"] + (["--force"] if force else []) + \
        (["--shadow"] if shadow else [])
    with open(os.devnull, "w") as dn:
        p = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=dn, stderr=dn, start_new_session=True,
                             env=dict(os.environ, AUQ_GUARD_DIR=gdir))
    while time.time() - t0 < wait_s:
        if os.path.exists(hb) and os.stat(hb).st_mtime >= t0 - 1:
            return "guard%s started (pid %d on %s); heartbeat fresh; log %s" % (
                " shadow (acts on nothing)" if shadow else "", p.pid, util.hostname(), os.path.join(sdir, "guard.log"))
        if p.poll() is not None:
            return "guard exited at once (rc %s): see %s" % (p.returncode, os.path.join(gdir, "guard.log"))
        time.sleep(0.3)
    return "guard started (pid %d) but no heartbeat after %d s: check %s" % (p.pid, wait_s,
                                                                             os.path.join(gdir, "guard.log"))


def stop(gdir=None):
    gdir = gdir or guard_dir()
    util.ensure_dir(gdir)
    util.atomic_write(os.path.join(gdir, "STOP"), "%s %s\n" % (util.iso(), util.hostname()))
    pidf = os.path.join(gdir, "guard.pid")
    msg = "STOP file written: the loop ends within 1 s wherever it runs"
    if os.path.isfile(pidf):
        try:
            pid, host = open(pidf).read().split()[:2]
            if host == util.hostname():
                os.kill(int(pid), signal.SIGTERM)
                msg += "; SIGTERM sent to pid %s" % pid
        except (ValueError, OSError):
            pass
    return msg + ". Held jobs stay held (`auqjob release <id>` starts one by hand)."


def drop_in(gdir, name, text):
    d = util.ensure_dir(os.path.join(gdir or guard_dir(), "overrides.d"))
    p = os.path.join(d, name)
    util.atomic_write(p, "# written by auqjob guard %s\n%s\n" % (util.iso(), text))
    return p


def explain_text(rep, jid):
    lines = rep.get("trace", {})
    out = []
    for k, v in sorted(lines.items()):
        out.append("%s:" % k)
        out += ["  - " + x for x in v]
    if not out:
        out.append("%s: not seen by the guard this cycle (not in the queue, ignored by IGNORE_PREFIXES, or not "
                   "managed and not pending)" % jid)
    return "\n".join(out)


def format_status(rep, h):
    lines = ["guard: %s" % ("ALIVE" if h["alive"] else "DOWN") + " (heartbeat %s)" % h["why"]]
    if rep.get("config_errors"):
        lines.append("CONFIG-REJECTED: " + "; ".join(rep["config_errors"]))
    for name, p in sorted(rep.get("pools", {}).items()):
        lines.append("  %-40s run %5d + committed %4d / cap %5d  free %5d  preempt=%s" % (
            name, p["run"], p["committed"], p["cap"], p["free"], p["preempt"]))
    lines.append("  virtual queue %d (%d ready), released-waiting %d, dead %d, keep %d" % (
        rep.get("queue", 0), rep.get("ready", 0), rep.get("released", 0), len(rep.get("dead", [])),
        len(rep.get("keep", []))))
    if rep.get("queue_by_project"):
        lines.append("  queued cores by project: " + ", ".join("%s %d" % kv for kv in sorted(rep["queue_by_project"].items())))
    return "\n".join(lines)
