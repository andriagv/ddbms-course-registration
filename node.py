"""A primary node: SQLite storage + write-ahead log (WAL) + lock manager.

Buffer policy (as in ARIES-style recovery):
  * WAL rule  - a change is appended to the WAL and fsync'ed BEFORE it can
                ever reach the database file.
  * no-force  - COMMIT only forces the COMMIT record to the WAL; data pages
                are written afterwards. A crash in between needs REDO.
  * steal     - dirty changes of an unfinished transaction MAY be written to
                the database file early (buffer eviction). A crash after that
                needs UNDO.

WAL record types (one JSON object per line):
  BEGIN, UPDATE(table, key, before, after), PREPARE, COMMIT(version), ABORT
"""

import json
import os
import sqlite3
import threading
import time

from lock_manager import LockManager
from util import DATA_DIR, crash_point, log

KEY_COLUMNS = {
    "Students": "student_id",
    "Courses": "course_id",
    "Enrollments": "enroll_id",
}


class NodeUnavailable(Exception):
    pass


def apply_image(conn, table, key, image):
    """Make the row `key` of `table` equal to `image` (None = row absent).

    Setting a row to an image is idempotent, so REDO/UNDO can safely be
    repeated if recovery itself is interrupted.
    """
    key_col = KEY_COLUMNS[table]
    if image is None:
        conn.execute(f"DELETE FROM {table} WHERE {key_col} = ?", (key,))
        return
    cols = list(image)
    placeholders = ", ".join("?" for _ in cols)
    updates = ", ".join(f"{c} = excluded.{c}" for c in cols if c != key_col)
    conn.execute(
        f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({placeholders}) "
        f"ON CONFLICT({key_col}) DO UPDATE SET {updates}",
        [image[c] for c in cols],
    )


class Node:
    def __init__(self, name, db_file, wal_file):
        self.name = name
        self.db_path = os.path.join(DATA_DIR, db_file)
        self.wal_path = os.path.join(DATA_DIR, wal_file)
        self.locks = LockManager(name)
        self.available = True           # set False to simulate a node outage
        self.fail_mode = None           # None | "vote_no" | "timeout" (2PC tests)
        self._io = threading.RLock()    # serialises file access inside the node
        self._dirty = {}                # txn -> [ops] not yet in the database
        self._stolen = {}               # txn -> [ops] written early (steal)
        self._lsn = self._last_lsn()

    # ------------------------------------------------------------------ basics
    def connect(self, readonly=False):
        if not self.available:
            raise NodeUnavailable(f"{self.name} is down")
        if readonly:
            conn = sqlite3.connect(f"file:{self.db_path}?mode=ro", uri=True)
        else:
            conn = sqlite3.connect(self.db_path)
            conn.execute("PRAGMA foreign_keys = ON")
        conn.row_factory = sqlite3.Row
        return conn

    def query(self, sql, params=()):
        with self._io:
            conn = self.connect(readonly=True)
            try:
                return [dict(r) for r in conn.execute(sql, params)]
            finally:
                conn.close()

    def data_version(self):
        rows = self.query("SELECT value FROM Meta WHERE key = 'data_version'")
        return int(rows[0]["value"])

    def fragment(self):
        return self.query("SELECT value FROM Meta WHERE key = 'fragment'")[0]["value"]

    # --------------------------------------------------------------------- WAL
    def _last_lsn(self):
        last = 0
        for rec in self.read_wal():
            last = max(last, rec["lsn"])
        return last

    def read_wal(self):
        if not os.path.exists(self.wal_path):
            return []
        records = []
        with open(self.wal_path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    records.append(json.loads(line))
                except json.JSONDecodeError:
                    break               # torn last write after a crash: ignore
        return records

    def _wal_append(self, record):
        """Append one record and force it to stable storage (fsync)."""
        with self._io:
            self._lsn += 1
            record = {"lsn": self._lsn, **record}
            with open(self.wal_path, "a", encoding="utf-8") as f:
                f.write(json.dumps(record) + "\n")
                f.flush()
                os.fsync(f.fileno())
            return record

    # ------------------------------------------------------- transaction steps
    def begin(self, txn_id):
        if not self.available:
            raise NodeUnavailable(f"{self.name} is down")
        self._dirty[txn_id] = []
        self._stolen[txn_id] = []
        self._wal_append({"txn": txn_id, "type": "BEGIN"})
        log(self.name, f"{txn_id} BEGIN")

    def lock(self, txn_id, table, key, mode, timeout=5.0):
        self.locks.acquire(txn_id, f"{table}:{key}", mode, timeout)

    def read_row(self, txn_id, table, key):
        """Read a row as seen by txn_id (its own uncommitted writes included).

        The caller must already hold an S or X lock on the row.
        """
        for op in reversed(self._dirty.get(txn_id, [])):
            if op["table"] == table and op["key"] == key:
                return op["after"]
        rows = self.query(f"SELECT * FROM {table} WHERE {KEY_COLUMNS[table]} = ?", (key,))
        return rows[0] if rows else None

    def write(self, txn_id, table, key, after):
        """Log the change (before/after images) first, keep it in the buffer."""
        before = self.read_row(txn_id, table, key)
        op = {"table": table, "key": key, "before": before, "after": after}
        rec = self._wal_append({"txn": txn_id, "type": "UPDATE", **op})
        self._dirty[txn_id].append(op)
        log(self.name, f"{txn_id} WAL lsn={rec['lsn']} UPDATE {table}[{key}] "
            f"{_short(before)} -> {_short(after)}", "grey")

    def steal_flush(self, txn_id):
        """Simulate buffer eviction: write UNCOMMITTED changes to the database."""
        ops = self._dirty.get(txn_id, [])
        with self._io:
            conn = self.connect()
            try:
                for op in ops:
                    apply_image(conn, op["table"], op["key"], op["after"])
                conn.commit()
            finally:
                conn.close()
        self._stolen[txn_id].extend(ops)
        self._dirty[txn_id] = []
        log(self.name, f"{txn_id} STEAL: {len(ops)} uncommitted change(s) "
            f"written to the database file", "magenta")

    # ----------------------------------------------------------- 2PC participant
    def prepare(self, txn_id):
        """Phase 1. Vote YES only if the changes satisfy every constraint."""
        if self.fail_mode == "timeout":
            log(self.name, f"{txn_id} PREPARE received ... node hangs, no answer", "red")
            time.sleep(1.5)             # longer than the coordinator's timeout
            return None
        if self.fail_mode == "vote_no":
            log(self.name, f"{txn_id} PREPARE -> vote NO (simulated local failure)", "red")
            return "NO"
        if not self.available:
            raise NodeUnavailable(f"{self.name} is down")

        # Dry run inside a database transaction that is always rolled back:
        # CHECK / FOREIGN KEY / UNIQUE constraints are verified before commit.
        ops = self._stolen.get(txn_id, []) + self._dirty.get(txn_id, [])
        with self._io:
            conn = self.connect()
            try:
                for op in ops:
                    apply_image(conn, op["table"], op["key"], op["after"])
            except sqlite3.IntegrityError as e:
                log(self.name, f"{txn_id} PREPARE -> vote NO ({e})", "red")
                return "NO"
            finally:
                conn.rollback()
                conn.close()
        self._wal_append({"txn": txn_id, "type": "PREPARE"})
        log(self.name, f"{txn_id} PREPARE logged -> vote YES", "green")
        return "YES"

    def commit(self, txn_id):
        """Phase 2 COMMIT: force COMMIT record, then write data (no-force)."""
        with self._io:
            ops = self._dirty.pop(txn_id, [])
            stolen = self._stolen.pop(txn_id, [])
            changed = bool(ops or stolen)
            version = self.data_version() + 1 if changed else self.data_version()
            rec = self._wal_append({"txn": txn_id, "type": "COMMIT", "version": version})
            log(self.name, f"{txn_id} WAL lsn={rec['lsn']} COMMIT (durable now)", "green")

            crash_point("after_commit_record")

            conn = self.connect()
            try:
                for op in ops:
                    apply_image(conn, op["table"], op["key"], op["after"])
                conn.execute("UPDATE Meta SET value = ? WHERE key = 'data_version'",
                             (str(version),))
                conn.commit()
            finally:
                conn.close()
        log(self.name, f"{txn_id} changes written to database, data_version = v{version}")
        self.locks.release_all(txn_id)

    def abort(self, txn_id):
        """Phase 2 ABORT: undo stolen changes, drop buffered ones, log ABORT."""
        with self._io:
            self._dirty.pop(txn_id, None)
            stolen = self._stolen.pop(txn_id, [])
            if stolen and self.available:
                conn = self.connect()
                try:
                    for op in reversed(stolen):
                        apply_image(conn, op["table"], op["key"], op["before"])
                    conn.commit()
                finally:
                    conn.close()
            if self.available:
                self._wal_append({"txn": txn_id, "type": "ABORT"})
        log(self.name, f"{txn_id} ABORT (changes rolled back)", "red")
        self.locks.release_all(txn_id)

    # ---------------------------------------------------------------- recovery
    def recover(self, coordinator_decision):
        """Restart recovery from the WAL.

        coordinator_decision(txn_id) -> "COMMIT" | "ABORT" | None
        is used for in-doubt transactions (PREPARE logged, no outcome).

        1. Analysis: find the outcome of every transaction in the WAL.
        2. REDO:     re-apply after-images of committed transactions (forward).
        3. UNDO:     restore before-images of unfinished ones (backward).
        """
        records = self.read_wal()
        txns = {}
        for rec in records:
            t = txns.setdefault(rec["txn"], {"ops": [], "status": "ACTIVE", "version": None})
            if rec["type"] == "UPDATE":
                t["ops"].append(rec)
            elif rec["type"] == "PREPARE":
                t["status"] = "PREPARED"
            elif rec["type"] == "COMMIT":
                t["status"], t["version"] = "COMMITTED", rec["version"]
            elif rec["type"] == "ABORT":
                t["status"] = "ABORTED"

        report = {"redo": [], "undo": [], "in_doubt": []}
        next_version = max([self.data_version()] +
                           [t["version"] for t in txns.values() if t["version"]])

        # In-doubt transactions: ask the coordinator (presumed abort).
        for txn_id, t in txns.items():
            if t["status"] == "PREPARED":
                decision = coordinator_decision(txn_id) or "ABORT"
                report["in_doubt"].append((txn_id, decision))
                log(self.name, f"RECOVERY {txn_id} is in doubt (PREPARED); "
                    f"coordinator decision = {decision}", "yellow")
                if decision == "COMMIT":
                    next_version += 1
                    t["version"] = next_version
                    self._wal_append({"txn": txn_id, "type": "COMMIT",
                                      "version": t["version"]})
                    t["status"] = "COMMITTED"
                else:
                    t["status"] = "ACTIVE"

        conn = self.connect()
        try:
            # REDO pass (forward, in log order)
            max_version = int(conn.execute(
                "SELECT value FROM Meta WHERE key = 'data_version'").fetchone()[0])
            for rec in records:
                if rec["type"] == "UPDATE" and txns[rec["txn"]]["status"] == "COMMITTED":
                    apply_image(conn, rec["table"], rec["key"], rec["after"])
                    log(self.name, f"RECOVERY REDO {rec['txn']} lsn={rec['lsn']} "
                        f"{rec['table']}[{rec['key']}] -> {_short(rec['after'])}", "green")
                    if rec["txn"] not in report["redo"]:
                        report["redo"].append(rec["txn"])
            for t in txns.values():
                if t["status"] == "COMMITTED" and t["version"]:
                    max_version = max(max_version, t["version"])
            conn.execute("UPDATE Meta SET value = ? WHERE key = 'data_version'",
                         (str(max_version),))

            # UNDO pass (backward)
            losers = [tid for tid, t in txns.items() if t["status"] == "ACTIVE"]
            for rec in reversed(records):
                if rec["type"] == "UPDATE" and rec["txn"] in losers:
                    apply_image(conn, rec["table"], rec["key"], rec["before"])
                    log(self.name, f"RECOVERY UNDO {rec['txn']} lsn={rec['lsn']} "
                        f"{rec['table']}[{rec['key']}] -> {_short(rec['before'])}", "red")
            conn.commit()
        finally:
            conn.close()

        for txn_id in losers:
            self._wal_append({"txn": txn_id, "type": "ABORT"})
            report["undo"].append(txn_id)
        log(self.name, f"RECOVERY done: REDO {report['redo'] or '-'}, "
            f"UNDO {report['undo'] or '-'}, data_version = v{self.data_version()}", "bold")
        return report


def _short(row):
    if row is None:
        return "(none)"
    if "enrolled" in row:
        return f"enrolled={row['enrolled']}/{row['capacity']}"
    return "{" + ", ".join(f"{k}={v}" for k, v in row.items() if k != "enrolled_at") + "}"
