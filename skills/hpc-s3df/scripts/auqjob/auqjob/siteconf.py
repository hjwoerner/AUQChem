# SPDX-License-Identifier: Apache-2.0
"""Site configuration: $AUQ_SITE_CONF or $AUQ_HOME/site.conf (KEY=VALUE, readable by bash and Python).

The only place for site facts (Slurm path, login nodes, array limit, time limits, memory node tags, preempt modes,
environment scrub list, the project Python). Code never contains host, account or partition names.
Association strings: '<account>@<partition>[^<qos>]' (the form `squeue %a` shows on sites that name accounts per
partition); QOS_<assoc>, PARTITION_<assoc>, SBATCH_ACCOUNT_<assoc> override the parsed parts.
"""
import os
import re

from . import util

DEFAULTS = {
    "SLURM_BIN": "",
    "LOGIN_NODES": "",
    "SSH_OPTS": "-o BatchMode=yes -o ConnectTimeout=10",
    "MAX_ARRAY_INDEX": "1000",            # Slurm default MaxArraySize 1001; set the site's value (e.g. 99)
    "MAX_TIME_DEFAULT": "2-00:00:00",
    "EXPORT_SCRUB": "MOLCAS_MEM MOLCAS_THREADS OMP_NUM_THREADS MKL_NUM_THREADS OPENBLAS_NUM_THREADS PYTHONPATH "
                    "PYTHONHOME PYTHONSTARTUP VIRTUAL_ENV CONDA_PREFIX LD_PRELOAD",
    "POLL_MAX_S": "270",
    "PY": "",
    "DEFAULT_ASSOC": "",
    "SCONTROL_ACCOUNT": "assoc",          # assoc: scontrol Account=<account>@<partition>; plain: Account=<account>
    "SQUEUE_ACCOUNT": "assoc",            # assoc: squeue %a already shows <account>@<partition>; plain: %a = account;
                                          # share: %a = <class>/<share> (ETH Euler: normal/es_x) -> <share>
    "CMDNOW_EXPIRE_H": "24",
    "SLURM_MODE": "",                     # force local|ssh|relay|mock (else detected)
    "TIME_FACTOR": "1.5",
    "STALE_SNAPSHOT_H": "6",
    "RELAY_HINT": "on a Slurm login node: cd <project>; ./commandNOW.sh",
    "PARTITION_MODE": "explicit",         # explicit: '<account>@<partition>' pools; auto: the scheduler picks the
                                          # partition (e.g. from the wall time) and pools are per account
}
VALID_PARTITION_MODE = ("explicit", "auto")
VALID_PREEMPT = ("cancel", "requeue", "suspend", "off", "none")


def conf_path():
    return os.environ.get("AUQ_SITE_CONF") or os.path.join(util.auq_home(), "site.conf")


class Site(object):
    def __init__(self, values=None, path=None, errors=None):
        self.path = path
        self.values = dict(DEFAULTS)
        self.values.update(values or {})
        self.errors = list(errors or [])
        self.loaded = values is not None

    # generic access
    def get(self, key, default=None):
        v = self.values.get(key)
        return default if v in (None, "") else v

    def int(self, key, default=0):
        try:
            return int(float(self.get(key, default)))
        except (TypeError, ValueError):
            return default

    def float(self, key, default=0.0):
        try:
            return float(self.get(key, default))
        except (TypeError, ValueError):
            return default

    def list(self, key):
        return (self.get(key, "") or "").split()

    # facts
    def max_array_index(self):
        return self.int("MAX_ARRAY_INDEX", 1000)

    def max_time_s(self, partition):
        v = self.get("MAX_TIME_%s" % partition) or self.get("MAX_TIME_DEFAULT")
        return util.slurm_seconds(v) if v else None

    def feature_mem(self, partition):
        return self.get("FEATURE_MEM_%s" % partition, "")

    def preempt_mode(self, assoc):
        """PREEMPT_MODE_<assoc> (also accepted without the ^qos part); 'off' when unknown."""
        v = self.get("PREEMPT_MODE_%s" % assoc)
        if v is None:
            v = self.get("PREEMPT_MODE_%s" % assoc.split("^")[0])
        return (v or "off").lower()

    def partition_auto(self):
        """PARTITION_MODE=auto: jobs are keyed by account only; sbatch gets -p only when an association names one."""
        return (self.get("PARTITION_MODE", "explicit") or "explicit").lower() == "auto"

    def scrub(self):
        return self.list("EXPORT_SCRUB")

    def poll_max(self):
        return self.int("POLL_MAX_S", 270)

    def assoc_triple(self, assoc):
        return assoc_triple(assoc, self)


def load(path=None):
    path = path or conf_path()
    if not os.path.isfile(path):
        return Site(None, path, [])
    vals, errs = util.read_kv(path)
    site = Site(vals, path, [e for _, e in errs])
    for k, v in vals.items():
        if k.startswith("PREEMPT_MODE_") and v.lower() not in VALID_PREEMPT:
            site.errors.append("%s=%s: use one of %s" % (k, v, "|".join(VALID_PREEMPT)))
        if k.startswith("MAX_TIME_") and util.slurm_seconds(v) is None:
            site.errors.append("%s=%s: not a Slurm time" % (k, v))
    if (site.values.get("PARTITION_MODE") or "explicit").lower() not in VALID_PARTITION_MODE:
        site.errors.append("PARTITION_MODE=%s: use one of %s" % (site.values.get("PARTITION_MODE"),
                                                                  "|".join(VALID_PARTITION_MODE)))
    if not re.match(r"^\d+$", site.values.get("MAX_ARRAY_INDEX", "")):
        site.errors.append("MAX_ARRAY_INDEX must be an integer")
    return site


def assoc_triple(assoc, site=None):
    """'<account>@<partition>[^<qos>]' -> (sbatch account, partition, qos)."""
    a = assoc.strip()
    qos = None
    if "^" in a:
        a, qos = a.split("^", 1)
    if "@" in a:
        acct, part = a.split("@", 1)
    else:
        acct, part = a, ""
    if site is not None:
        part = site.get("PARTITION_%s" % assoc, part)
        qos = site.get("QOS_%s" % assoc, qos)
        acct = site.get("SBATCH_ACCOUNT_%s" % assoc, acct)
    return acct, part, (qos or "normal")


def assoc_key(account, partition, qos=None):
    """Normalize what squeue shows into '<account>@<partition>' (+ '^qos' when qos is set and not normal)."""
    a = account or ""
    if "@" not in a and partition:
        a = "%s@%s" % (a, partition)
    a = a.split("^")[0]
    if qos and qos not in ("normal", ""):
        return a + "^" + qos
    return a


def assoc_matches(configured, job_assoc):
    """A configured association matches a job's normalized key; '^qos' is compared only when configured."""
    c = configured.strip()
    if "^" in c:
        return c == job_assoc
    return c == job_assoc.split("^")[0]
