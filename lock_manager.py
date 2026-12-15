"""Row-level lock manager with Shared (S) / Exclusive (X) locks and Strict 2PL.

Compatibility matrix:
            held S   held X
    want S    yes      no
    want X    no       no

Strict two-phase locking:
  * growing phase   - a transaction only acquires locks;
  * shrinking phase - starts at COMMIT/ABORT, when ALL locks are released
                      at once. After that the transaction may not lock again.

A request that cannot be granted waits. If it waits longer than `timeout`
it fails; the caller then aborts the transaction (this also breaks deadlocks).
"""

import threading
import time

from util import log


class LockTimeout(Exception):
    pass


class TwoPhaseViolation(Exception):
    pass


class LockManager:
    def __init__(self, owner):
        self.owner = owner                  # node name, for log lines
        self._cond = threading.Condition()
        self._table = {}                    # resource -> {"mode": "S"|"X", "holders": set}
        self._shrinking = set()             # transactions that already released

    @staticmethod
    def _compatible(entry, txn_id, mode):
        if entry is None or not entry["holders"]:
            return True
        holders = entry["holders"]
        if holders == {txn_id}:
            return True                     # re-entry or S -> X upgrade
        return mode == "S" and entry["mode"] == "S"

    def acquire(self, txn_id, resource, mode, timeout=5.0):
        assert mode in ("S", "X")
        with self._cond:
            if txn_id in self._shrinking:
                raise TwoPhaseViolation(
                    f"{txn_id} already released locks and cannot lock {resource}")

            entry = self._table.get(resource)
            if entry and txn_id in entry["holders"] and \
                    (entry["mode"] == "X" or mode == "S"):
                return                      # already holds a strong enough lock

            waited = False
            started = time.time()
            while not self._compatible(self._table.get(resource), txn_id, mode):
                if not waited:
                    held = self._table[resource]
                    others = ", ".join(sorted(held["holders"] - {txn_id}))
                    log(self.owner, f"{txn_id} WAITS for {mode}({resource}) "
                        f"held as {held['mode']} by {others}", "yellow")
                    waited = True
                remaining = timeout - (time.time() - started)
                if remaining <= 0:
                    log(self.owner, f"{txn_id} lock TIMEOUT on {mode}({resource})", "red")
                    raise LockTimeout(f"{txn_id} timed out waiting for {mode}({resource})")
                self._cond.wait(remaining)

            entry = self._table.setdefault(resource, {"mode": mode, "holders": set()})
            if mode == "X":
                entry["mode"] = "X"         # new X lock or upgrade S -> X
            entry["holders"].add(txn_id)
            suffix = f" after waiting {time.time() - started:.2f}s" if waited else ""
            log(self.owner, f"{txn_id} acquired {mode}({resource}){suffix}", "cyan")

    def release_all(self, txn_id):
        """Shrinking phase: release every lock of the transaction at once."""
        with self._cond:
            released = []
            for resource, entry in list(self._table.items()):
                if txn_id in entry["holders"]:
                    entry["holders"].discard(txn_id)
                    released.append(f"{entry['mode']}({resource})")
                    if not entry["holders"]:
                        del self._table[resource]
            self._shrinking.add(txn_id)
            if released:
                log(self.owner, f"{txn_id} released {', '.join(released)}", "cyan")
            self._cond.notify_all()

    def held_by(self, txn_id):
        with self._cond:
            return {r: e["mode"] for r, e in self._table.items() if txn_id in e["holders"]}
