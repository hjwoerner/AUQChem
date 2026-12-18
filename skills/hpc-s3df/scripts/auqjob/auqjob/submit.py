# SPDX-License-Identifier: Apache-2.0
"""auqjob submit <stage> [units...]: the one way jobs enter Slurm.

flock logs/.submit.lock -> duplicate check per stage+version+unit (live in squeue, or marker present) -> dependencies
from the manifest/--after (a dead dependency refuses: DEP-DEAD) -> wall-time budget (est_h x time_factor clamped to
MAX_TIME_<partition>; UNBUDGETED tag + warning) -> association (restart=none never goes to a preempting one) ->
arrays chunked at MAX_ARRAY_INDEX, %N dropped when guard-managed -> sbatch --hold (always; --no-hold is logged)
--comment auq:p=..;s=..;v=..;u=..;r=..;pr=..;b=.. --kill-on-invalid-dep=yes, restart flags, environment scrubbed ->
numeric id check ("SUBMISSION FAILED") -> ledger line. Every escape hatch used is logged in the ledger `overrides`.
"""
import json
import os
import re

from . import ledger as ledger_mod
from . import manifest as manifest_mod
from . import siteconf, util
from .slurm import Shim, SchedUnknown, make_tag

DEAD = ("FAILED", "CANCELLED", "TIMEOUT", "PREEMPTED", "OUT_OF_MEMORY", "NODE_FAIL", "BOOT_FAIL", "DEADLINE")


class Options(object):
    def __init__(self, **kw):
        self.after = []
        self.dry_run = False
        self.no_hold = False
        self.force_dup = False
        self.rerun_done = False
        self.keep_throttle = False
        self.throttle = None
        self.time = None
        self.to_cmdnow = False
        self.assoc = None
        self.allow_preempt = False
        self.ignore_dead_deps = False
        self.begin = None
        self.sbatch = []
        self.reason = ""
        self.force_units = False
        self.quiet = False
        self.__dict__.update(kw)


def project_log(project_dir, dry=False):
    return util.EventLog(os.path.join(project_dir, "logs", "auqjob.log"), dry=dry)


def register_project(project_dir):
    home = util.auq_home()
    util.ensure_dir(home)
    reg = os.path.join(home, "projects.txt")
    have = set()
    if os.path.isfile(reg):
        with open(reg) as f:
            have = {ln.strip() for ln in f}
    if project_dir not in have:
        with open(reg, "a") as f:
            f.write(project_dir + "\n")


def relay_line(stage, units, o):
    a = ["auqjob", "submit", stage] + list(units or [])
    for d in o.after:
        a += ["--after", d]
    for flag, attr in (("--no-hold", "no_hold"), ("--force-dup", "force_dup"), ("--rerun-done", "rerun_done"),
                       ("--keep-throttle", "keep_throttle"), ("--allow-preempt", "allow_preempt"),
                       ("--ignore-dead-deps", "ignore_dead_deps"), ("--force-units", "force_units")):
        if getattr(o, attr):
            a.append(flag)
    for flag, attr in (("--time", "time"), ("--assoc", "assoc"), ("--begin", "begin"), ("--throttle", "throttle"),
                       ("--reason", "reason")):
        if getattr(o, attr):
            a += [flag, str(getattr(o, attr))]
    for s in o.sbatch:
        a += ["--sbatch", s]
    return util.shell_join(a)


def live_index(shim):
    """{job key: Job} of the live queue (array tasks expanded)."""
    return {j["id"]: j for j in shim.squeue()}


def unit_state(shim, keys, live, acct_cache):
    """Scheduler state of a ledger job key: live squeue state, else sacct state, else 'UNKNOWN'."""
    out = {}
    missing = [k for k in keys if k not in live]
    if missing:
        acct = shim.sacct(jobs=sorted({k.split("_")[0] for k in missing}))
        acct_cache.update(acct)
    for k in keys:
        if k in live:
            out[k] = live[k]["state"]
        elif k in acct_cache:
            out[k] = acct_cache[k]["State"]
        else:
            out[k] = "UNKNOWN"
    return out


def budget(st, site, partition, o):
    """(time string, budget tag, messages)."""
    msgs = []
    mx = site.max_time_s(partition)
    factor = st.time_factor or site.float("TIME_FACTOR", 1.5)
    if o.time:
        t = util.slurm_seconds(o.time) if ":" in str(o.time) or "-" in str(o.time) else float(o.time) * 3600
        tag = "ok" if (st.est_h and st.est_h * 3600 <= t) else "UNBUDGETED"
        msgs.append("--time %s given (override)" % o.time)
        if tag == "UNBUDGETED":
            msgs.append("UNBUDGETED: est_h %s does not fit the given --time" % st.est_h)
        return util.fmt_slurm_time(t), tag, msgs
    if st.time and not st.est_h:
        t = util.slurm_seconds(st.time)
        msgs.append("UNBUDGETED: stage %s has time=%s but no est_h/phases; measure the cost (qc-workflow cost test) "
                    "and set est_h" % (st.name, st.time))
        return util.fmt_slurm_time(t), "UNBUDGETED", msgs
    if not st.est_h:
        t = mx or 86400
        msgs.append("UNBUDGETED: stage %s has no est_h/phases: submitting with the partition maximum %s. Run a cost "
                    "test first (qc-workflow gate), set est_h (or phases incl. the last one, e.g. a final multistate "
                    "coupling) in config/stages.ini" % (st.name, util.fmt_slurm_time(t)))
        return util.fmt_slurm_time(t), "UNBUDGETED", msgs
    want = st.est_h * factor * 3600
    tag = "ok"
    if mx and st.est_h * 3600 > mx:
        tag = "UNBUDGETED"
        msgs.append("UNBUDGETED: est_h %.1f h > the %s limit %s: it cannot finish in one job. Split it into stages "
                    "(phases: %s), make it checkpointed (restart=resume), or reduce the work" % (
                        st.est_h, partition, util.fmt_slurm_time(mx),
                        " ".join("%s:%g" % p for p in st.phases) or "none given"))
        want = mx
    elif mx and want > mx:
        msgs.append("note: est_h %.1f h x %.2f = %.1f h clamped to the %s limit %s (margin below x%.2f)" % (
            st.est_h, factor, want / 3600, partition, util.fmt_slurm_time(mx), factor))
        want = mx
    return util.fmt_slurm_time(want), tag, msgs


def pick_assoc(st, site, o, overrides):
    cands = ([o.assoc] if o.assoc else []) + list(st.assoc) + site.list("DEFAULT_ASSOC")
    if not cands:
        raise util.AuqError("stage %s: no association: set assoc= in [project] or the stage, DEFAULT_ASSOC in "
                            "site.conf, or pass --assoc <account>@<partition>" % st.name)
    if st.restart == "none" and not o.allow_preempt:
        ok = [a for a in cands if site.preempt_mode(a) not in ("cancel", "requeue")]
        if not ok:
            raise util.AuqError("stage %s has restart=none, but every association offered (%s) preempts "
                                "(PREEMPT_MODE cancel|requeue): a preemption would lose the run. Give a "
                                "non-preemptable association, or --allow-preempt (logged)" % (st.name, " ".join(cands)))
        if ok[0] != cands[0]:
            print("note: %s preempts and stage %s has restart=none: submitting to %s instead" % (cands[0], st.name, ok[0]))
        return ok[0]
    if st.restart == "none" and o.allow_preempt:
        overrides.append("allow-preempt")
    return cands[0]


def resolve_deps(shim, led, man, st, o, overrides, live, acct_cache):
    """(['afterok:123', 'afterany:456'], [dep stage names], messages)."""
    deps, stages, msgs = [], [], []
    wanted = []
    cli = list(o.after)
    if "none" in cli:
        overrides.append("after-none")
        cli = [c for c in cli if c != "none"]
    else:
        wanted = list(st.after)
    for c in cli:
        kind = "ok"
        if ":" in c and not re.match(r"^after", c):
            c, kind = c.split(":", 1)
        if re.match(r"^after\w*:", c):
            deps.append(c)
        elif re.match(r"^\d+(_\d+)?$", c):
            deps.append("after%s:%s" % (kind, c))
        else:
            wanted.append((c, kind))
    for dep_stage, kind in wanted:
        ds = man.stage(dep_stage)
        stages.append(dep_stage)
        latest = led.latest_by_unit(dep_stage, ds.version)
        if not latest:
            if ds.marker and all(ds.marker_present(u) for u in ds.all_units()):
                continue
            raise util.AuqError("stage %s depends on %s (%s), which was never submitted in version %s and is not "
                                "complete. Submit it first, or --after none (logged)" % (st.name, dep_stage, kind, ds.version))
        keys = {}
        for (_, _, unit), recs in latest.items():
            rec, key = recs[-1]
            keys[key] = (rec, unit)
        states = unit_state(shim, list(keys), live, acct_cache)
        live_ids, dead = set(), []
        for k, s in states.items():
            rec, unit = keys[k]
            if s in ("PENDING", "RUNNING", "REQUEUE_HOLD", "CONFIGURING", "COMPLETING", "SUSPENDED"):
                live_ids.add(str(rec["job_id"]))
            elif s in DEAD and not ds.marker_present(unit):
                dead.append("%s=%s" % (k, s))
            elif s == "UNKNOWN" and not ds.marker_present(unit):
                msgs.append("dependency %s unit %s (%s): state unknown (purged from sacct?), treated as done" % (
                    dep_stage, unit, k))
        if dead and kind == "ok":
            if not o.ignore_dead_deps:
                raise util.AuqError("DEP-DEAD: %s needs %s:ok, but %s. Resubmit them first (`auqjob resume %s`), "
                                    "or --ignore-dead-deps (logged)" % (st.name, dep_stage, ", ".join(dead[:6]), dep_stage))
            overrides.append("ignore-dead-deps")
        for jid in sorted(live_ids, key=int):
            deps.append("after%s:%s" % ("ok" if kind == "ok" else "any", jid))
    return deps, stages, msgs


def submit(project_dir, stage_name, units=None, o=None, site=None, shim=None):
    o = o or Options()
    site = site or siteconf.load()
    man = manifest_mod.Manifest(project_dir)
    st = man.stage(stage_name)
    errs = [e for e in man.errors if e.startswith("[%s]" % stage_name) or e.startswith("stage %s" % stage_name)]
    if errs:
        raise util.AuqError("manifest errors for stage %s:\n  %s" % (stage_name, "\n  ".join(errs)))
    log = project_log(project_dir, dry=o.dry_run)
    shim = shim or Shim(site, project_dir, dry_run=o.dry_run, to_cmdnow=o.to_cmdnow, log=log)
    if (shim.mode == "relay" or o.to_cmdnow) and not o.dry_run:
        line = relay_line(stage_name, units, o)
        shim.draft().add(line, why=o.reason or "submit %s" % stage_name)
        log("INFO", "SUBMIT-RELAYED", stage=stage_name, cmd=line)
        print("-> commandNOW draft: %s\n   (the duplicate check runs when the human runs it; `auqjob cmdnow finalize`)" % line)
        return []
    lock = os.path.join(project_dir, "logs", ".submit.lock")
    if o.dry_run:
        return _submit(project_dir, man, st, units, o, site, shim, log)
    with util.flocked(lock, timeout=120, what="submit lock"):
        return _submit(project_dir, man, st, units, o, site, shim, log)


def _submit(project_dir, man, st, units, o, site, shim, log):
    overrides = []
    for flag, attr in (("no-hold", "no_hold"), ("force-dup", "force_dup"), ("rerun-done", "rerun_done"),
                       ("keep-throttle", "keep_throttle"), ("force-units", "force_units")):
        if getattr(o, attr):
            overrides.append(flag)
    hold = not o.no_hold and man.managed
    if not man.managed and not o.no_hold:
        overrides.append("unmanaged-no-hold")
        print("note: [project] managed = no: submitted without --hold (the guard does not manage this project)")
    all_units = st.all_units()
    if units:
        unknown = [u for u in units if u not in all_units]
        if unknown and st.is_array() and not o.force_units:
            raise util.AuqError("units not in %s: %s (--force-units to submit them anyway)" % (st.array, " ".join(unknown)))
        sel = list(units)
    else:
        sel = all_units
    led = ledger_mod.Ledger(project_dir)
    try:
        live = live_index(shim)
    except SchedUnknown as e:
        raise util.AuqError("cannot check for duplicates: %s" % e)
    acct_cache = {}
    # ---- duplicates (F10)
    latest = led.latest_by_unit(st.name, st.version)
    todo, skipped = [], []
    for u in sel:
        recs = latest.get((st.name, st.version, u), [])
        live_keys = [k for _, k in recs if k in live and live[k]["state"] not in ("COMPLETED",)]
        tagged = [j for j in live.values() if j["tag"].get("p") == man.name and j["tag"].get("s") == st.name
                  and j["tag"].get("v") == st.version and j["tag"].get("u") == u]
        if (live_keys or tagged) and not o.force_dup:
            skipped.append((u, "live job %s" % ",".join(live_keys or [j["id"] for j in tagged])))
            continue
        if st.marker and st.marker_present(u) and not o.rerun_done:
            skipped.append((u, "marker present (done): --rerun-done to redo"))
            continue
        todo.append(u)
    for u, why in skipped:
        print("skip %s/%s: %s" % (st.name, u, why))
    if not todo:
        print("nothing to submit for %s (%d unit(s) skipped)" % (st.name, len(skipped)))
        return []
    # ---- dependencies (F7)
    deps, dep_stages, msgs = resolve_deps(shim, led, man, st, o, overrides, live, acct_cache)
    # ---- association, budget (F4, F6)
    assoc = pick_assoc(st, site, o, overrides)
    acct, part, _ = siteconf.assoc_triple(assoc, site)
    qos = shim.assoc_qos(assoc) if shim.mode != "relay" else siteconf.assoc_triple(assoc, site)[2]
    tstr, btag, bmsgs = budget(st, site, part, o)
    msgs += bmsgs
    for m in msgs:
        print(("WARNING " if m.startswith("UNBUDGETED") else "") + m)
    # ---- arrays (F1, F8)
    throttle = o.throttle or st.throttle
    if throttle and man.managed and not o.keep_throttle:
        print("note: dropped the %%%s array throttle: the project is guard-managed and the guard releases within the "
              "cap (a throttle only produces JobArrayTaskLimit). --keep-throttle keeps it (logged)" % throttle)
        throttle = None
    chunks = [[u] for u in todo]
    if st.is_array():
        n = site.max_array_index() + 1
        chunks = [todo[i:i + n] for i in range(0, len(todo), n)]
        if len(chunks) > 1:
            print("note: %d units > MAX_ARRAY_INDEX+1 = %d: %d array chunks" % (len(todo), n, len(chunks)))
    restart_flags = {"resume": ["--requeue", "--open-mode=append", "--signal=B:USR1@600"],
                     "rerun": ["--requeue", "--open-mode=append", "--signal=B:USR1@300"],
                     "none": ["--no-requeue", "--signal=B:USR1@600"]}[st.restart]
    scrub = site.scrub()
    stamp = util.stamp()
    recs = []
    for ci, chunk in enumerate(chunks):
        unit_tag = ("%s..%s(%d)" % (chunk[0], chunk[-1], len(chunk)) if len(chunk) > 1 else chunk[0]) \
            if st.is_array() else chunk[0]
        name = st.job_name(None if st.is_array() else chunk[0])
        tag = make_tag(p=man.name, s=st.name, v=st.version, u=unit_tag, r=st.restart, pr=st.prio,
                       b=("%g" % st.est_h) if st.est_h else "UNBUDGETED", g=None if man.managed else "0")
        envd = os.path.join(project_dir, "logs", "auqjob", "env")
        envfile = os.path.join(envd, "%s_%s_%s_c%d.env" % (st.name, st.version, stamp, ci))
        imap = None
        env = {"AUQ_PROJECT_DIR": project_dir, "AUQ_PROJECT": man.name, "AUQ_STAGE": st.name,
               "AUQ_VERSION": st.version, "AUQ_RESTART": st.restart, "AUQ_STALL_MIN": "%g" % st.stall_min,
               "AUQ_GRACE_MIN": "%g" % st.grace_min, "AUQ_RETRIES": str(st.retries), "AUQ_MARKER": st.marker,
               "AUQ_PROGRESS": st.progress, "AUQ_CHECK": st.check, "AUQ_HOME": util.auq_home(), "AUQ_OFFSET": "0",
               "AUQ_EST_H": "%g" % st.est_h if st.est_h else "", "AUQ_TIME_LIMIT": tstr}
        if st.is_array():
            imap = os.path.join(project_dir, "logs", "auqjob", "index", "%s_%s_%s_c%d.txt" % (st.name, st.version, stamp, ci))
            env["AUQ_INDEX_MAP"] = imap
        else:
            env["AUQ_UNIT"] = chunk[0]
        for kv in st.export:
            k, _, v = kv.partition("=")
            env[k] = v
        args = ["--parsable"]
        if hold:
            args.append("--hold")
        args += ["-J", name, "-A", acct] + (["-p", part] if part else [])
        if qos and qos != "normal":
            args.append("--qos=%s" % qos)
        args += ["-c", str(st.cpus)]
        if st.mem:
            args.append("--mem=%s" % st.mem)
        args += ["-t", tstr, "--comment=%s" % tag, "--kill-on-invalid-dep=yes", "--chdir=%s" % project_dir]
        args += restart_flags
        extra = (st.sbatch.split() if st.sbatch else []) + list(o.sbatch)
        if not any(x in ("-o", "--output") or x.startswith("--output=") for x in extra):
            args.append("--output=logs/slurm/%%x-%s.out" % ("%A_%a" if st.is_array() else "%j"))
        if st.is_array():
            arr = "0-%d" % (len(chunk) - 1)
            if throttle:
                arr += "%%%s" % str(throttle).lstrip("%")
            args.append("--array=%s" % arr)
        if deps:
            args.append("--dependency=%s" % ",".join(deps))
        begin = o.begin or st.begin
        if begin:
            args.append("--begin=%s" % begin)
        args += extra
        args.append("--export=ALL,AUQ_ENV_FILE=%s,AUQ_JOB_SH=%s" % (envfile, util.JOB_SH))
        args.append(st.path(st.script))
        if st.args:
            args += st.args.replace("{unit}", chunk[0] if not st.is_array() else "").split()
        rec = {"ts": util.iso(), "project": man.name, "stage": st.name, "version": st.version, "units": chunk,
               "job_id": None, "array": ("0-%d" % (len(chunk) - 1)) if st.is_array() else "", "index_map": imap,
               "offset": 0, "name": name, "assoc": assoc, "partition": part, "qos": qos, "cpus": st.cpus,
               "time": tstr, "est_h": st.est_h, "budget": btag, "restart": st.restart, "prio": st.prio,
               "deps": deps, "dep_stages": dep_stages, "mode": shim.mode, "host": util.hostname(),
               "cmdnow": os.environ.get("AUQ_CMDNOW", ""), "argv": ["sbatch"] + args, "reason": o.reason,
               "overrides": sorted(set(overrides)), "held": hold, "env_file": envfile, "tag": tag}
        env_text = "".join("export %s=%s\n" % (k, util.shell_join([v])) for k, v in sorted(env.items()))
        if o.dry_run:
            print("[dry-run] env file %s:\n%s" % (envfile, "".join("    " + ln + "\n" for ln in env_text.splitlines())))
            if imap:
                print("[dry-run] index map %s: %s" % (imap, " ".join(chunk)))
            print("[dry-run] scrubbed from the environment: %s" % " ".join(k for k in scrub if k in os.environ))
            shim.sbatch(args, scrub)
            print("[dry-run] ledger record: %s" % json.dumps(rec, sort_keys=True))
            recs.append(rec)
            continue
        util.ensure_dir(envd)
        util.ensure_dir(os.path.join(project_dir, "logs", "slurm"))
        util.atomic_write(envfile, env_text)
        if imap:
            util.ensure_dir(os.path.dirname(imap))
            util.atomic_write(imap, "".join(u + "\n" for u in chunk))
        r = shim.sbatch(args, scrub)
        if r.refused:
            shim.draft().add(relay_line(st.name, chunk, o), why="sbatch REFUSED here: %s" % r.err.strip()[-120:])
            log("WARN", "ACT-REFUSED", cmd="sbatch", stage=st.name, err=r.err.strip()[-200:])
            raise util.AuqError("SUBMISSION REFUSED (%s): written to the commandNOW draft, not retried" % r.err.strip())
        if not r.job_id:
            log("ERROR", "SUBMISSION-FAILED", stage=st.name, rc=r.rc, err=(r.err or r.out).strip()[-300:])
            raise util.AuqError("SUBMISSION FAILED for %s (rc %s): %s" % (name, r.rc, (r.err or r.out).strip()[-500:]))
        rec["job_id"] = r.job_id
        led.append(rec)
        log("INFO", "SUBMIT", stage=st.name, version=st.version, job=r.job_id, units=len(chunk), assoc=assoc,
            time=tstr, budget=btag, held=hold, deps=",".join(deps) or None,
            overrides=",".join(rec["overrides"]) or None)
        print("submitted %s %s (%d unit%s, %s, %s, %s%s)" % (name, r.job_id, len(chunk), "" if len(chunk) == 1 else "s",
                                                           assoc, tstr, "held" if hold else "NOT held",
                                                           ", budget " + btag if btag != "ok" else ""))
        recs.append(rec)
    if recs and not o.dry_run:
        register_project(project_dir)
        if hold:
            from . import guard as guard_mod
            h = guard_mod.health()
            if not h["alive"]:
                print("GUARD-DOWN: %d job(s) held, but the guard heartbeat is %s. Start it on a login node "
                      "(`auqjob guard run`, via a commandNOW), or release by hand (`auqjob release <id>`)" % (
                          len(recs), h["why"]))
    return recs
