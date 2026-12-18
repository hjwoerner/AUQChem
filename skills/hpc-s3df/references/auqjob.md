# auqjob: the AUQChem job layer (architecture, CLI, config, formats, fix-it map, cut-over)

Code: `skills/hpc-s3df/scripts/auqjob/` (Python >= 3.8 stdlib + bash >= 4; Apache-2.0). Self-test: `$PY bin/auqjob
selftest` (offline, mock Slurm, about 1 min). Status tags as in [slurm_accounts_and_moves.md](slurm_accounts_and_moves.md);
everything below is **[mock]** (tested 23 Nov 2026 against `mock_slurm/`) unless marked otherwise. The live canaries
at the end turn it into **[validated]**.

## 1. Architecture
```
config/stages.ini ─> auqjob submit ─> shim ─> Slurm ─> auqjob guard (service) ─> auqjob_job.sh ─> run/<key>.*
       │                  │ logs/jobs.jsonl (ledger)                                         │
       └── retire ────────┴───────────> status / audit <──── squeue/sacct (or snapshot) ─────┘ ─> cmdnow ─> user
```
| Module | Does | Owns (files) |
|---|---|---|
| `siteconf.py` | site facts: Slurm path, login nodes, limits, node tags, preempt modes, env scrub, PY | `$AUQ_HOME/site.conf` |
| `manifest.py` | stages, units, budgets, restart class, markers, gates, deps, versions; `retire` edits | `<proj>/config/stages.ini` |
| `ledger.py` | append-only submission records | `<proj>/logs/jobs.jsonl` |
| `slurm.py` (shim) | the only code that runs Slurm: modes, `act()`, `move()` read-back, guarded `cancel()` | — |
| `submit.py` | lock, duplicate check, deps, budget, routing safety, arrays, hold, tag, env scrub, ledger | `logs/.submit.lock`, `logs/auqjob/{env,index}/` |
| `guard.py` | per-user caps, virtual queue, reason classes, routing, over-cap protection, drop-ins | `$AUQ_HOME/guard/` |
| `auqjob_job.sh` | job side: heartbeat, progress stall, finish-hang, deadline, USR1, exit codes | `<proj>/run/<key>.*` |
| `status.py` | sched / run / result columns, flags, `Next:`; audit + claim check | `logs/auqjob/gates.json` (cache) |
| `cmdnow.py` | versioned, run-once, expiring commandNOW | `<proj>/commandNOW.sh`, `logs/commandNOW.d/` |
| `ops.py` | finalize, retire, resume, snapshot, wait/watch, doctor | `_archive/`, `logs/slurm_snapshot/` |

`<key>` = `<jobid>_<index>` for array tasks, else `<jobid>` (the `squeue -r %i` form).

## 2. Access modes (the shim)
| Mode | When | Read-only calls | Mutating calls |
|---|---|---|---|
| `local` | `squeue` on PATH or under `SLURM_BIN` (user's login shell) | live | run, logged |
| `ssh` | a `LOGIN_NODES` host answers `ssh -o BatchMode=yes <node> true` in 10 s (result cached 10 min) | via ssh | via ssh (`env -u <scrub> sbatch`) |
| `relay` | neither (agent sandbox) | newest `logs/slurm_snapshot/*.tsv`, with its age | appended to the commandNOW draft |
| `mock` | `AUQ_SLURM_MODE=mock` | `mock_slurm/` | `mock_slurm/` |
- Force with `--mode` or `AUQ_SLURM_MODE`. `auqjob doctor` prints the mode and why.
- **A refusal is final.** A mutating call that is denied (permission error) is logged `ACT-REFUSED` and written to the
  draft for the human; the shim never retries through another route or mode. An agent whose tool call is blocked by its
  own safety check uses `--to-cmdnow` (or relay mode) for the same action: the human runs it.
- `move(job, assoc)`: one `scontrol update JobId Partition Account QOS [Features without the memory tag]`, then
  `squeue -j` read-back of `%a|%P|%q`. A mismatch is `MOVE-NOT-APPLIED` and the guard does not release (a partial
  update returns 0 and changes nothing). `sbatch --test-only` does not validate QoS: the read-back is the real check.
- `cancel(id, name, states)`: scancel only if the queue shows this id with this name in PD/R; otherwise `skip`.

## 3. CLI
| Command | Key options (escape hatches are logged) |
|---|---|
| `submit <stage> [units]` | `--dry-run`, `--after stage[:ok\|any]\|<id>\|none`, `--no-hold`, `--force-dup`, `--rerun-done`, `--keep-throttle`, `--throttle N`, `--time T`, `--assoc A`, `--allow-preempt`, `--ignore-dead-deps`, `--begin`, `--sbatch OPT`, `--to-cmdnow`, `--reason` |
| `status` | `--json`, `--all`, `--no-gates`, `--next` |
| `audit` | `--all-projects` (`$AUQ_HOME/projects.txt`), `--to-cmdnow`, `--json` |
| `resume [stage]` | `--dry-run`, `--trust-ledger`, `--to-cmdnow`, `--no-rewire` |
| `retire <stage> <version> "<decision>"` | — |
| `finalize <unit dir>` | `--tag`, `--key GLOB`, `--max-mb`, `--again` (new archive), `--unprotect` |
| `cmdnow new "<why>"` / `add [--why W] [--raw] -- auqjob ...` / `show` / `finalize [--expires-h H]` / `list [--all-projects]` | `--global` = `$AUQ_HOME` |
| `guard start\|run\|once\|status\|explain <id>\|stop\|clear-avoid [<id>\|all]\|first <id>\|keep <id> [until F TEXT]\|check-config` | `--dry-run`, `--json`, `--cached`, `--shadow`, `--remove`, `--max-cycles`, `--force` |
| `cancel <id> --name N [--states PD,R]`, `move <id> <assoc>`, `release <id>`, `hold <id>`, `requeuehold <id>` | `--to-cmdnow` |
| `snapshot` | `--quiet`, `--global` |
| `wait <cond> --max 270`, `watch <cond>` | conds `file:<p>[:<text>]`, `job:<id>[:<STATE>]`, `stage:<s>[:done\|idle]`, `guard`, `cmdnow:<vN>`; `--allow-long` |
| `doctor` | `--require-slurm` (commandNOW preamble) |
| `selftest` | `-k <pattern>`, `-v` |

## 4. Configuration
**site.conf** (`$AUQ_SITE_CONF` or `$AUQ_HOME/site.conf`; [template](../scripts/auqjob/templates/site.conf.example)):
`SLURM_BIN`, `LOGIN_NODES`, `SSH_OPTS`, `PY`, `SLURM_MODE`, `RELAY_HINT`, `MAX_ARRAY_INDEX` (MaxArraySize - 1),
`MAX_TIME_DEFAULT`, `MAX_TIME_<partition>`, `TIME_FACTOR` (1.5), `FEATURE_MEM_<partition>`, `DEFAULT_ASSOC`,
`SCONTROL_ACCOUNT`/`SQUEUE_ACCOUNT` (`assoc` = accounts named `<account>@<partition>`; `SQUEUE_ACCOUNT=share` for
sites that show `-A <share>` as `<class>/<share>`, such as ETH Euler's `normal/es_x`: jobs are keyed by `<share>`), `PARTITION_MODE`
(`explicit` default; `auto` on sites whose scheduler picks the partition from the wall time, such as ETH Euler: an
association is then the bare `<account>`, sbatch gets no `-p`, the guard keeps one pool per account across partitions,
moves set no `Partition=` and no `QOS=` (Euler refuses QOS updates; the QOS follows the account); `<account>@<partition>` still forces a partition), `QOS_<assoc>`,
`PARTITION_<assoc>`, `SBATCH_ACCOUNT_<assoc>`, `PREEMPT_MODE_<assoc>` (cancel|requeue|suspend|off), `EXPORT_SCRUB`,
`POLL_MAX_S` (270), `CMDNOW_EXPIRE_H` (24), `STALE_SNAPSHOT_H` (6).

**stages.ini** ([template](../scripts/auqjob/templates/stages.ini.example)): `[project]` name, prefix, managed, assoc,
time_factor, claims. Per stage: script, args, cpus, mem, est_h | phases (`name:h ...`, summed, include the LAST phase),
time_factor, time, restart (none|resume|rerun), prio, array (task list; unit = first token per line) | units, marker
(`path[:text]`, `{unit}`), progress (glob), stall_min, grace_min (10), retries (1), gate (command, exit 0 = PASS;
`none` = the marker suffices), check (in-run check command), after (`stage:ok|any`), version, retired, assoc,
throttle, export (`KEY=VAL`), begin, sbatch.

**guard.conf** (`$AUQ_HOME/guard/guard.conf`; [template](../scripts/auqjob/templates/guard.conf.example)), validated
every cycle: `ASSOCS`, `CAP_PCT`, `NIGHT_PCT`, `NIGHT_START`, `NIGHT_END`, `PCT_<assoc>`, `BASE_<assoc>` (`N` or
`N until YYYY-MM-DD HH:MM then M`), `CAP_<assoc>` (absolute cores), `INTERVAL`, `MANAGED` (tag|dirs|both),
`MANAGED_DIRS`, `IGNORE_PREFIXES`, `PREEMPT_MODE_<assoc>`, `QOS_<assoc>`, `PREFER_RESTART_<none|resume|rerun>`,
`PREFER_<name prefix>` (legacy override), `PREFER_default`, `BUDGET_<project>=<assoc>:<cores> ...`,
`CLASS_SHARE_<prio>`, `TRAJ_SHARE` + `TRAJ_NAME` (legacy), `RESTART_<prefix>`/`PRIO_<prefix>` (untagged legacy jobs;
default restart=none), `BLOCKED_GRACE_S` (120), `WAIT_OK_EXTRA` (reason prefixes that are a normal wait on this site, never
re-held or avoided; ETH Euler: `ReqNodeNotAvail`), `STALE_S` (900), `AVOID_S` (3600), `FULL_S` (1800),
`REQUEUE_OVERCAP` (yes), `ROUTE_NONE_TO_PREEMPT` (no; logged when used), `MAX_RELEASE`, `ALERT_FAILS` (3),
`FIRST_FILE`/`KEEP_FILE` (legacy id lists). Drop-ins `overrides.d/*.conf` (written by the CLI): `FIRST=<id>`,
`KEEP=<id> [until <file> <text>]`, `CLEAR_AVOID=<id|*>`, or any key above (later files win). A legacy `core_cap.conf`
is read as it is (`AUQ_GUARD_CONF=<file>`); the guard never edits it.

## 5. Formats
- **Tag** (`--comment`, `squeue %k`): `auq:p=<project>;s=<stage>;v=<version>;u=<unit|first..last(n)>;r=<restart>;pr=<prio>;b=<est_h|UNBUDGETED>[;g=0]` (`g=0`: project not guard-managed).
- **Ledger** `logs/jobs.jsonl`, one object per submission: `ts project stage version units job_id array index_map
  offset name assoc partition qos cpus time est_h budget restart prio deps dep_stages mode host cmdnow argv reason
  overrides held env_file tag`. Written only by `submit`; never edit by hand (a legacy `jobs.tsv` stays read-only).
- **Event logs** (project `logs/auqjob.log`, guard `guard.log`), one event per line:
  `2026-11-23T00:38:13 INFO cycle assoc=<a> run=240 committed=0 cap=240 queue=33 ready=21`. Events: `SUBMIT`,
  `SUBMIT-RELAYED`, `SUBMISSION-FAILED`, `ACT` (act=hold|release|requeue|cancel|clear-avoid), `ACT-RELAYED`,
  `ACT-REFUSED`, `CANCEL-SKIP`, `MOVE-NOT-APPLIED`, `MOVE-FAILED`, `avoid`, `assoc-full`, `dead`,
  `OVERCAP-PROTECTED`, `overcap-unmanaged`, `override`, `CONFIG-REJECTED`, `config-accepted`, `cycle-failed`,
  `ALERT caps-not-enforced`, `recovered`, `reload`, `reload-refused`, `guard-started`, `guard-stopped`, `RETIRE`,
  `FINALIZE`, `CMDNOW-FINALIZED`. Parse with `util.parse_kv_line`. The guard log rotates daily to
  `guard.log.<date>` (suffix `_2`, `_3` ... instead of overwriting); there is no `nohup.out` copy.
- **Guard dir**: `guard.conf`, `overrides.d/`, `state.json` (guard-owned: released, avoid, requeued, full, dead),
  `last_good.json`, `status.json` (the interface: `guard status --json`), `heartbeat` (`<ts> <host> <pid>`), `ALERT`,
  `guard.pid`, `STOP`, `shadow/`.
- **Job wrapper files** `run/<key>.json` (start, host, stage, unit, limit), `.hb` (heartbeat, 60 s), `.progress`
  (`i n msg`), `.deadline` (epoch, written by anyone to extend or shorten), `.timelimit`, `.end.json` (rc, reason,
  wall_s, core_h), `.<name>.pgid`.
- **commandNOW**: `commandNOW.sh` (latest, 555) and `logs/commandNOW.d/{draft.json, vN.sh, vN.meta.json, vN.draft.json,
  vN.log, vN.done, vN.partial, .run.lock}`; vN never overwritten.
- **Snapshots** `logs/slurm_snapshot/<ts>.{squeue,sacct}.tsv` + `.guard.json` (`#` header line with time, host, mode).

## 6. Job wrapper contract (`auqjob_job.sh`)
`source "$AUQ_JOB_SH"; auq_begin; auq_set_unit; auq_need <files>; auq_run [opts] -- cmd; auq_progress i n; auq_end`.
`auq_run` options: `--stall-min`, `--grace-min`, `--retries`, `--progress GLOB`, `--marker FILE[:TEXT]` (`""` = none),
`--check CMD` (in-run check; failing -> stop, exit `AUQ_CHECK_RC`), `--before CMD` (before every attempt, e.g. insert
a restart keyword), `--name`, `--return` (a stall left after the retries returns 75 and a failure returns its rc
to the caller instead of ending the job; for callers with their own retry policy such as openmolcas `run_molcas.sh`;
time limit, deadline and check-stop still end the job). Call `auq_run` in the job shell itself, never inside a
`( subshell )`: the TERM/USR1 traps, `AUQ_PGID` and the heartbeat live there (a subshell call lost USR1 and TERM
handling and killed the heartbeat in the joint test). [mock, 23 Nov 2026: tests/integration/test_run_molcas_under_auqjob.sh]
Exit codes: **0** done, **3** missing input, **4** deterministic failure (failed again after `retries`; `resume`
never retries it), **75** retryable (stall, time limit, deadline, external signal). Knobs: `AUQ_POLL_S` (60),
`AUQ_HB_S` (60), `AUQ_KILL_GRACE_S` (60), `AUQ_USR1_ACTION` (term|forward|wait), `AUQ_CHECK_RC`. A stall is "none
of the progress files changed for stall_min" (a `.status`-type file for OpenMolcas), never a fixed timeout shorter than
the Slurm limit. Templates: [stage_array.slurm](../scripts/auqjob/templates/stage_array.slurm),
[sharc_trajectory.slurm](../scripts/auqjob/templates/sharc_trajectory.slurm); code-specific job scripts that source the
wrapper: openmolcas [molcas_array.slurm](../../openmolcas/scripts/molcas_array.slurm) (via `run_molcas.sh`), sharc
[run_trajectory.slurm](../../sharc/scripts/run_trajectory.slurm).

## 7. Fix-it map (where a maintainer looks; test = `tests/<file>::<test>`)
| # | Symptom | Look at | Component | Regression test |
|---|---|---|---|---|
| F1 | released jobs bounce on `JobArrayTaskLimit` | `guard.log WARN avoid ... reason=`; `guard explain <id>` | `guard.reason_class`, submit drops `%N` | test_guard `wait_ok`, test_submit `F1` |
| F2 | `--begin` releases avoided | same | `guard.reason_class` | test_guard `F1_F2` |
| F3 | long run preempted, never back | status `PREEMPTED-NOT-RESUBMITTED`; `site.conf PREEMPT_MODE_*` | resume | test_status `F3`, test_core mock |
| F4 | non-restartable job requeued/preempted | ledger `restart`; `guard.log ACT act=requeue`, `OVERCAP-PROTECTED` | submit tag + guard routing | test_guard `F4` x2, test_submit `F4` |
| F5 | finished but still RUNNING | `run/<key>.*`; status `HUNG-AFTER-DONE` | `auq_run` finish-hang | test_jobwrapper `F5` x3, test_status `F5` |
| F6 | time limit hit | manifest est_h/phases; status `WILL-TIMEOUT`, `UNBUDGETED`; `run/<key>.timelimit` | submit budget, USR1 trap | test_submit `F6`, test_jobwrapper `F6`, test_status `F6` |
| F7 | chain blocked | audit `DEP-DEAD`, ledger `deps` | submit deps, resume rewire | test_submit `F7`, test_status `F7` |
| F8 | array rejected | submit stderr; `MAX_ARRAY_INDEX` | submit chunking | test_submit `F8`, test_core mock |
| F9 | move silently not applied | `guard.log WARN MOVE-NOT-APPLIED` | `shim.move` | test_guard `F9`, test_core mock |
| F10 | duplicates | audit `DUPLICATE`; `commandNOW.d/vN.done` | submit lock+dup, cmdnow token | test_submit `F10` x2, test_cmdnow_ops `F10` |
| F11 | which commandNOW? | `auqjob cmdnow list --all-projects` | cmdnow | test_cmdnow_ops `F10_F11`, `F11` |
| F12 | blocked action | the commandNOW draft; `ACT-REFUSED` | shim relay | test_cmdnow_ops `F12`, test_submit `F12` |
| F13 | operator change needs state edits | `overrides.d/` | guard CLI drop-ins | test_guard `F13` |
| F14 | a config/code edit breaks the guard | `CONFIG-REJECTED`, `reload-refused`, `ALERT` | guard validate/reload | test_guard `F14` x3, `loop_alert` |
| F15 | agent sleeps past the cache | `wait` caps at `POLL_MAX_S` | ops.wait / watch | test_cmdnow_ops `F15` |
| F16 | status overstates | `status --json` sched/run/result | status | test_status `F16` |
| F17 | dropped model still running | audit `SUPERSEDED` | retire + audit | test_status `F17` |
| F18 | slow for no reason | ledger `argv`, env file, job log `env` line | submit scrub, `auq_begin` | test_submit `F18` |
| F19 | edited a running script | inode changes (`.new` + `mv`), 555 | util.atomic_write | test_cmdnow_ops `F10_F11` |
| F20 | second cap mechanism | `guard status --json` pools | guard `BUDGET_` | test_guard `F20` |
| F21 | a backup overwritten | `_2` suffixes | util.archive_name | test_ops `F21`, test_guard `F21` |
| F22 | running jobs requeued "over cap" although nothing grew | `WARN limit-lookup-empty`, `limits_last_good.json` | guard `assoc_limit`: an empty `scontrol show assoc_mgr` answer is never cached and never 0 (last good limit, else the pool is left alone) | test_guard `F22` |

## 8. Not testable offline, and the live canaries (a user-run commandNOW; never run by the agent)
Offline the mock cannot settle: the real preempt mode of each QoS (F3), whether the site's `scontrol update` needs all
three fields and what `%a` shows (F9), the real MaxArraySize (F8), that Slurm delivers `--signal=B:USR1@<s>` to the
batch shell (F6), ssh reachability from the agent node, and the agent-side safety check (F12). Canary project: a copy
of [stages.ini.example](../scripts/auqjob/templates/stages.ini.example) with one-unit stages `canary_none`
(restart=none, est_h 0.05) and `canary_resume` (restart=resume), script = a `sleep 120` job on the wrapper.
```
auqjob cmdnow new "auqjob live canaries: 1-core jobs < 5 min each, then cancelled"
auqjob cmdnow add -- auqjob doctor
auqjob cmdnow add --raw -- "sacctmgr -nP show qos format=name,preemptmode"    # F3: settles PREEMPT_MODE_*
auqjob cmdnow add --raw -- "scontrol show config | grep -i MaxArraySize"       # F8: MAX_ARRAY_INDEX
auqjob cmdnow add -- auqjob submit canary_none --assoc <account>@<partition-a>   # held
auqjob cmdnow add -- auqjob submit canary_resume --assoc <account>@<partition-a> --time 0:03:00 --sbatch=--signal=B:USR1@60
auqjob cmdnow add -- auqjob guard once --dry-run                                 # restart=none never to a preempt pool
auqjob cmdnow finalize
```
Then, per association, a second commandNOW: `auqjob move <id> <assoc>` (must print "read back"), `auqjob release
<id>`, `auqjob wait job:<id>:RUNNING --max 270`, `auqjob cancel <id> --name <name>`. Expected: the USR1 canary ends with
exit 75 and `run/<key>.timelimit`; `status` shows sched TIMEOUT or COMPLETED with the right stop class.

## 9. Cut-over from a running legacy guard (plan; the user runs it, the agent never does)
1. **Freeze**: no edits of the live guard code or config during the switch; copy (not move) the legacy config to
   `$AUQ_HOME/guard/guard.conf`, or point `AUQ_GUARD_CONF` at it; `auqjob guard check-config` must say OK.
   Add `PREEMPT_MODE_<assoc>` for the preemptable pools and `RESTART_<prefix>` for untagged legacy jobs that really
   restart (default for untagged jobs: restart=none, i.e. never requeued).
2. **Shadow day**: `auqjob guard start --shadow` on a login node (acts on nothing; state and log in
   `guard/shadow/`). Next day compare `shadow/guard.log` `ACT` lines with the legacy log: same releases otherwise, but
   no requeue of restart=none jobs and no avoid on JobArrayTaskLimit/BeginTime. `auqjob guard stop --shadow`.
3. **Switch** with one commandNOW (user-run): stop the legacy loop the way it documents (its own `stop` command), wait
   for its pid file to disappear, `auqjob guard start`, `auqjob wait guard --max 270`, `auqjob guard status`. The
   held jobs stay held through the switch; the new guard picks them up (held = priority 0).
4. **Verify** within 2 cycles: a `cycle` line per association, a fresh heartbeat, no `CONFIG-REJECTED`, no `ALERT`.
5. **Rollback**: `auqjob guard stop`, restart the legacy loop with its own start command; nothing else changed.
6. Projects then move one by one: `config/stages.ini` + `auqjob submit` (tagged jobs), legacy `MANAGED_DIRS` last.

## 10. Known limits (1.0)
- The guard does not wait for a SHARC step boundary before requeueing a `resume` job (the legacy guard did for one
  layout); restartable programs must checkpoint on TERM or tolerate losing the current step.
- `HELD-ORPHAN` (a keep-until condition that can never come true) is not detected yet; `guard status` lists keeps.
- Claim checking reads only "<stage> ... N of M done" lines in the files listed in `claims`.
- No replay tool for old squeue snapshots (the shadow day replaces it).
