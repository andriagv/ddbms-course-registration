"""Read replica of Node_A with asynchronous log shipping.

* sync() ships the primary's WAL and applies ONLY committed transactions,
  in commit order. Nothing happens automatically: between two sync() calls
  the replica lags behind the primary, exactly like asynchronous replication.
* Every read compares the replica's data_version with the primary's.
  - replica == primary          -> FRESH
  - replica <  primary          -> STALE (flagged, or refused)
  - primary cannot be contacted -> UNVERIFIED (freshness cannot be checked)
"""

import os
import sqlite3

from node import NodeUnavailable, apply_image
from util import DATA_DIR, log

REPLICA_DB = os.path.join(DATA_DIR, "replica_a.db")


class StaleRead(Exception):
    pass


class Replica:
    name = "Replica_A"

    def __init__(self, primary):
        self.primary = primary

    def _connect(self):
        conn = sqlite3.connect(REPLICA_DB)
        conn.row_factory = sqlite3.Row
        return conn

    def _meta(self, conn, key, default="0"):
        row = conn.execute("SELECT value FROM Meta WHERE key = ?", (key,)).fetchone()
        return row[0] if row else default

    def version(self):
        conn = self._connect()
        try:
            return int(self._meta(conn, "data_version"))
        finally:
            conn.close()

    # ----------------------------------------------------------- replication
    def sync(self):
        """Apply committed transactions from the primary WAL that are new."""
        records = self.primary.read_wal()
        conn = self._connect()
        try:
            last = int(self._meta(conn, "last_applied_lsn"))
            ops = {}
            applied = []
            for rec in records:
                if rec["type"] == "UPDATE":
                    ops.setdefault(rec["txn"], []).append(rec)
                elif rec["type"] == "COMMIT" and rec["lsn"] > last:
                    for op in ops.get(rec["txn"], []):
                        apply_image(conn, op["table"], op["key"], op["after"])
                    conn.execute("UPDATE Meta SET value = ? WHERE key = 'data_version'",
                                 (str(rec["version"]),))
                    conn.execute("INSERT OR REPLACE INTO Meta VALUES "
                                 "('last_applied_lsn', ?)", (str(rec["lsn"]),))
                    applied.append(rec["txn"])
            conn.commit()
        finally:
            conn.close()
        log(self.name, f"SYNC applied committed txns {applied or '-'}; "
            f"replica now v{self.version()}", "magenta")
        return applied

    # ----------------------------------------------------------------- reads
    def freshness(self):
        replica_v = self.version()
        try:
            primary_v = self.primary.data_version()
        except NodeUnavailable:
            return "UNVERIFIED", (f"Stale data possible: replica at v{replica_v}, "
                                  f"primary {self.primary.name} unreachable")
        if replica_v < primary_v:
            return "STALE", f"Stale data: replica v{replica_v} < primary v{primary_v}"
        return "FRESH", f"Fresh: replica v{replica_v} == primary v{primary_v}"

    def read_courses(self, require_fresh=False):
        """Read Courses from the replica with an explicit freshness label.

        require_fresh=True refuses to answer instead of returning old data.
        """
        status, note = self.freshness()
        if require_fresh and status != "FRESH":
            log(self.name, f"READ REFUSED - {note}", "red")
            raise StaleRead(note)
        conn = self._connect()
        try:
            rows = [dict(r) for r in conn.execute(
                "SELECT course_id, title, capacity, enrolled FROM Courses ORDER BY course_id")]
        finally:
            conn.close()
        log(self.name, f"READ [{status}] {note}",
            "green" if status == "FRESH" else "yellow")
        return {"status": status, "note": note, "rows": rows}
