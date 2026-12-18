# SPDX-License-Identifier: Apache-2.0
"""PARTITION_MODE=auto (sites where the scheduler picks the partition from the wall time, e.g. ETH Euler):
no -p on sbatch, jobs keyed by account, one guard pool per account across partitions, moves without Partition=,
config validation. The default (explicit) mode is covered by every other test file."""
import os
import unittest

from helpers import Base, STAGES, write
from auqjob import guard, ledger, siteconf, submit

SITE_AUTO = """
PARTITION_MODE=auto
SQUEUE_ACCOUNT=plain
SCONTROL_ACCOUNT=plain
MAX_ARRAY_INDEX=99
MAX_TIME_DEFAULT=5-00:00:00
DEFAULT_ASSOC=acctA
POLL_MAX_S=5
RELAY_HINT=on a login node: ./commandNOW.sh
"""

GUARD_AUTO = """
ASSOCS=acctA
BASE_acctA=64
CAP_PCT=100
NIGHT_PCT=100
INTERVAL=1
MANAGED=both
"""


class AutoBase(Base):
    site_conf = SITE_AUTO
    guard_conf = GUARD_AUTO
    stages = STAGES.replace("assoc = acctA@partA", "assoc = acctA")
    mock_config = {"autostart": False}


class TestPartitionAuto(AutoBase):
    def test_site_flag(self):
        self.assertTrue(self.site.partition_auto())
        self.assertEqual(siteconf.assoc_triple("acctA", self.site), ("acctA", "", "normal"))
        self.assertEqual(self.site.errors, [])

    def test_bad_mode_rejected(self):
        write(os.path.join(self.home, "site.conf"), SITE_AUTO.replace("=auto", "=sometimes"))
        self.assertTrue(any("PARTITION_MODE" in e for e in siteconf.load().errors))

    def test_submit_has_no_partition_flag(self):
        recs = submit.submit(self.proj, "orb", o=submit.Options(), site=self.site, shim=self.shim())
        self.assertEqual(len(recs), 1)
        sb = [c for c in self.mstate()["calls"] if c[1] == "sbatch"][-1]
        self.assertIn("-A", sb)
        self.assertNotIn("-p", sb)
        self.assertNotIn("--partition", " ".join(sb[1:]))
        r = ledger.Ledger(self.proj).records()[0]
        self.assertEqual(r["assoc"], "acctA")
        self.assertEqual(r["time"], "00:45:00")                              # MAX_TIME_DEFAULT applies, no clamp

    def test_explicit_partition_still_honoured(self):
        submit.submit(self.proj, "orb", o=submit.Options(assoc="acctA@partB"), site=self.site, shim=self.shim())
        sb = [c for c in self.mstate()["calls"] if c[1] == "sbatch"][-1]
        self.assertEqual(sb[sb.index("-p") + 1], "partB")

    def test_jobs_keyed_by_account_across_partitions(self):
        self.add_job("3000", account="acctA@partA", partition="partA", state="RUNNING", cpus=8)
        self.add_job("3001", account="acctA@partB", partition="partB", state="RUNNING", cpus=8)
        jobs = {j["id"]: j for j in self.shim().squeue()}
        self.assertEqual(jobs["3000"]["assoc"], "acctA")
        self.assertEqual(jobs["3001"]["assoc"], "acctA")
        self.assertEqual(jobs["3001"]["partition"], "partB")                 # the partition itself is still shown


class TestGuardPartitionAuto(AutoBase):
    def test_one_pool_per_account_across_partitions(self):
        # 32 cores already run in two different (time-based) partitions; the 64-core pool has room for 2 x 16 more
        self.add_job("4000", account="acctA@partA", partition="partA", state="RUNNING", cpus=16,
                     comment=self.tag(r="none", u="r0"), name="exa-val")
        self.add_job("4001", account="acctA@partB", partition="partB", state="RUNNING", cpus=16,
                     comment=self.tag(r="none", u="r1"), name="exa-val")
        for i in range(4):
            self.add_job("410%d" % i, cpus=16, prio=0, reason="JobHeldUser", account="acctA@partB",
                         partition="partB", comment=self.tag(r="none", u="h%d" % i), name="exa-val")
        rep = guard.cycle(self.gctx())
        self.assertEqual(rep["released_now"], 2)
        pool = rep["pools"]["acctA"]
        self.assertEqual(pool["run"] + pool["committed"], 64)
        self.assertEqual(pool["cap"], 64)
        released = [k for k in ("4100", "4101", "4102", "4103") if self.job(k)["prio"] != 0]
        self.assertEqual(len(released), 2)
        for k in released:                                                   # released in place, partition untouched
            self.assertEqual(self.job(k)["partition"], "partB")


class TestWaitOkExtra(AutoBase):
    REASON = "ReqNodeNotAvail, UnavailableNodes:eu-a2p-[001,103]"

    def released_then_reason(self, conf_extra=""):
        write(os.path.join(self.gdir, "guard.conf"), GUARD_AUTO + conf_extra)
        self.add_job("5000", cpus=16, prio=0, reason="JobHeldUser", comment=self.tag(r="none"), name="exa-val")
        guard.cycle(self.gctx())
        self.assertNotEqual(self.job("5000")["prio"], 0)
        self.ctl("advance", 2000)                                            # > BLOCKED_GRACE_S and STALE_S
        self.ctl("set", "5000", "reason=" + self.REASON)
        return guard.cycle(self.gctx())

    def test_default_treats_reqnodenotavail_as_blocked(self):
        self.released_then_reason()
        self.assertEqual(self.job("5000")["prio"], 0)                        # re-held (S3DF behaviour, unchanged)
        self.assertIn("WARN avoid id=5000", self.glog())

    def test_wait_ok_extra_keeps_job_queued(self):
        rep = self.released_then_reason("WAIT_OK_EXTRA=ReqNodeNotAvail\n")
        self.assertNotEqual(self.job("5000")["prio"], 0)                     # still released, just waiting
        self.assertNotIn("WARN avoid", self.glog())
        self.assertEqual(rep["pools"]["acctA"]["committed"], 16)             # its cores stay counted

    def test_key_is_known(self):
        write(os.path.join(self.gdir, "guard.conf"), GUARD_AUTO + "WAIT_OK_EXTRA=ReqNodeNotAvail\n")
        c, errors, warnings, _ = guard.read_config(self.gdir)
        self.assertEqual((errors, warnings), ([], []))
        self.assertEqual(c.list("WAIT_OK_EXTRA"), ["ReqNodeNotAvail"])


class TestEulerShareAccount(AutoBase):
    """ETH Euler: -A es_x shows as account 'normal/es_x' (or bigmem/es_x), QOS 'es_x/normal/4'; QOS updates refused."""
    site_conf = SITE_AUTO.replace("SQUEUE_ACCOUNT=plain", "SQUEUE_ACCOUNT=share")

    def test_jobs_keyed_by_share(self):
        self.add_job("6000", account="normal/acctA", partition="normal.4h", qos="acctA/normal/4")
        self.add_job("6001", account="bigmem/acctA", partition="bigmem.24h", qos="acctA/bigmem/4")
        jobs = {j["id"]: j for j in self.shim().squeue()}
        for k in ("6000", "6001"):
            self.assertTrue(siteconf.assoc_matches("acctA", jobs[k]["assoc"]), jobs[k]["assoc"])

    def test_guard_releases_in_place_without_update(self):
        self.add_job("6100", cpus=1, prio=0, reason="JobHeldUser", account="normal/acctA", partition="normal.4h",
                     qos="acctA/normal/4", comment=self.tag(r="none"), name="exa-val")
        rep = guard.cycle(self.gctx())
        self.assertEqual(rep["released_now"], 1)
        self.assertNotEqual(self.job("6100")["prio"], 0)
        calls = [c for c in self.mstate()["calls"] if c[1] == "scontrol" and "update" in c]
        self.assertEqual(calls, [])

    def test_move_sends_no_qos_in_auto_mode(self):
        self.add_job("6200", cpus=1, prio=0, reason="JobHeldUser", account="normal/acctB", partition="normal.4h",
                     qos="acctB/normal/4")
        j = [x for x in self.shim().squeue() if x["id"] == "6200"][0]
        self.shim().move(j, "acctA", why="test")
        upd = [c for c in self.mstate()["calls"] if c[1] == "scontrol" and "update" in c][-1]
        self.assertIn("Account=acctA", upd)
        self.assertFalse(any(str(a).startswith("QOS=") for a in upd), upd)

if __name__ == "__main__":
    unittest.main()
