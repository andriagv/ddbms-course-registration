"""Transaction coordinator: two-phase commit, RBAC and the audit log.

Every client request goes through the coordinator:

    request -> authorize (RBAC + scope) -> transaction (2PL + 2PC) -> audit log
"""

import os
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout

from lock_manager import LockTimeout
from node import Node, NodeUnavailable
from util import DATA_DIR, crash_point, log, pause_point

COORDINATOR_DB = os.path.join(DATA_DIR, "coordinator.db")
PREPARE_TIMEOUT = 1.0     # seconds the coordinator waits for a vote

# ---------------------------------------------------------------- RBAC model
# Role -> allowed actions. Scope rules are checked in _authorize().
ROLE_PERMISSIONS = {
    "Student":   {"view_enrollments", "enroll"},
    "Registrar": {"view_enrollments", "enroll", "update_capacity"},
}

# Registrars are staff accounts. Every student account is its student_id.
STAFF = {
    "REG_CS":  {"role": "Registrar", "faculty": "CS"},
    "REG_BUS": {"role": "Registrar", "faculty": "BUS"},
}

COORDINATOR_DDL = """
CREATE TABLE IF NOT EXISTS AuditLog (
    request_id TEXT PRIMARY KEY,
    ts         TEXT NOT NULL,
    actor      TEXT NOT NULL,
    role       TEXT NOT NULL,
    action     TEXT NOT NULL,
    target     TEXT NOT NULL,
    result     TEXT NOT NULL,   -- DENIED | OK | COMMITTED | ABORTED
    reason     TEXT NOT NULL
);
-- The audit log is append-only: nobody (not even the Registrar) may change it.
CREATE TRIGGER IF NOT EXISTS audit_no_update BEFORE UPDATE ON AuditLog
BEGIN SELECT RAISE(ABORT, 'audit log is append-only'); END;
CREATE TRIGGER IF NOT EXISTS audit_no_delete BEFORE DELETE ON AuditLog
BEGIN SELECT RAISE(ABORT, 'audit log is append-only'); END;

-- Durable 2PC decisions, written BEFORE phase 2 starts.
CREATE TABLE IF NOT EXISTS Decisions (
    txn_id   TEXT PRIMARY KEY,
    decision TEXT NOT NULL CHECK (decision IN ('COMMIT', 'ABORT')),
    ts       TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS Counters (
    name  TEXT PRIMARY KEY,
    value INTEGER NOT NULL
);
"""


class AccessDenied(Exception):
    pass


class TxnAborted(Exception):
    pass


def make_nodes():
    return {
        "Node_A": Node("Node_A", "node_a.db", "wal_node_a.log"),
        "Node_B": Node("Node_B", "node_b.db", "wal_node_b.log"),
    }


class Coordinator:
    def __init__(self, nodes=None):
        self.nodes = nodes or make_nodes()
        self._lock = threading.Lock()
        conn = self._db()
        conn.executescript(COORDINATOR_DDL)
        conn.close()

    # ------------------------------------------------------------- utilities
    def _db(self):
        return sqlite3.connect(COORDINATOR_DB, timeout=10)

    def _next(self, name, prefix):
        with self._lock:
            conn = self._db()
            conn.execute("INSERT OR IGNORE INTO Counters VALUES (?, 0)", (name,))
            conn.execute("UPDATE Counters SET value = value + 1 WHERE name = ?", (name,))
            value = conn.execute("SELECT value FROM Counters WHERE name = ?",
                                 (name,)).fetchone()[0]
            conn.commit()
            conn.close()
        return f"{prefix}{value:03d}"

    def decision_of(self, txn_id):
        conn = self._db()
        row = conn.execute("SELECT decision FROM Decisions WHERE txn_id = ?",
                           (txn_id,)).fetchone()
        conn.close()
        return row[0] if row else None

    def _record_decision(self, txn_id, decision):
        conn = self._db()
        conn.execute("INSERT OR REPLACE INTO Decisions VALUES (?, ?, ?)",
                     (txn_id, decision, time.strftime("%Y-%m-%d %H:%M:%S")))
        conn.commit()
        conn.close()

    def audit(self, request_id, actor, role, action, target, result, reason):
        conn = self._db()
        conn.execute("INSERT INTO AuditLog VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                     (request_id, time.strftime("%Y-%m-%d %H:%M:%S"), actor, role,
                      action, target, result, reason))
        conn.commit()
        conn.close()
        tint = {"DENIED": "red", "ABORTED": "red"}.get(result, "green")
        log("AUDIT", f"{request_id} actor={actor} action={action} target={target} "
            f"result={result} reason={reason}", tint)

    def audit_rows(self):
        conn = self._db()
        conn.row_factory = sqlite3.Row
        rows = [dict(r) for r in conn.execute("SELECT * FROM AuditLog ORDER BY request_id")]
        conn.close()
        return rows

    # --------------------------------------------------------------- catalog
    def locate(self, table, key):
        """Global directory: which node stores this row (fragment lookup)."""
        key_col = {"Students": "student_id", "Courses": "course_id"}[table]
        for node in self.nodes.values():
            if node.available and node.query(
                    f"SELECT 1 FROM {table} WHERE {key_col} = ?", (key,)):
                return node
        return None

    # ------------------------------------------------------------------ RBAC
    def _identity(self, actor):
        if actor in STAFF:
            return STAFF[actor]
        if self.locate("Students", actor):
            return {"role": "Student", "student_id": actor}
        raise AccessDenied(f"unknown actor {actor}")

    def _authorize(self, actor, action, student_id=None, course_id=None):
        """Return the role, or raise AccessDenied. Checks role AND scope."""
        ident = self._identity(actor)
        role = ident["role"]
        if action not in ROLE_PERMISSIONS[role]:
            raise AccessDenied(f"role {role} has no permission '{action}'")
        if role == "Student" and student_id and student_id != ident["student_id"]:
            raise AccessDenied("a student may only act on his/her own records")
        if role == "Registrar":
            if course_id:
                node = self.locate("Courses", course_id)
                if node is None or node.fragment() != ident["faculty"]:
                    raise AccessDenied(
                        f"course {course_id} is outside scope faculty={ident['faculty']}")
            elif student_id:
                node = self.locate("Students", student_id)
                if node is None or node.fragment() != ident["faculty"]:
                    raise AccessDenied(
                        f"student {student_id} is outside scope faculty={ident['faculty']}")
        return role

    def _guarded(self, actor, action, target, **scope):
        request_id = self._next("request", "R")
        try:
            role = self._authorize(actor, action, **scope)
        except AccessDenied as e:
            role = STAFF.get(actor, {}).get("role", "Student")
            self.audit(request_id, actor, role, action, target, "DENIED", str(e))
            return request_id, None
        return request_id, role

    # ------------------------------------------------------- two-phase commit
    def two_phase_commit(self, txn_id, participants):
        names = ", ".join(p.name for p in participants)
        log("COORDINATOR", f"{txn_id} 2PC phase 1: PREPARE -> {names}", "blue")
        votes = {}
        pool = ThreadPoolExecutor(max_workers=len(participants))
        futures = {p.name: pool.submit(p.prepare, txn_id) for p in participants}
        deadline = time.time() + PREPARE_TIMEOUT
        for name, fut in futures.items():
            try:
                remaining = max(0.0, deadline - time.time())
                votes[name] = fut.result(timeout=remaining) or "TIMEOUT"
            except (FutureTimeout, NodeUnavailable):
                votes[name] = "TIMEOUT"
        pool.shutdown(wait=False)       # do not wait for a hanging participant
        log("COORDINATOR", f"{txn_id} votes: {votes}", "blue")

        decision = "COMMIT" if all(v == "YES" for v in votes.values()) else "ABORT"
        # The decision is made durable before anybody is told about it.
        self._record_decision(txn_id, decision)
        log("COORDINATOR", f"{txn_id} decision {decision} logged; "
            f"2PC phase 2: {decision} -> {names}", "blue")
        crash_point("after_decision")

        for p in participants:
            if decision == "COMMIT":
                p.commit(txn_id)
            else:
                p.abort(txn_id)
        bad = {n: v for n, v in votes.items() if v != "YES"}
        return decision, (f"votes {bad}" if bad else "all participants voted YES")

    def _abort_all(self, txn_id, participants):
        self._record_decision(txn_id, "ABORT")
        for p in participants:
            p.abort(txn_id)

    # ------------------------------------------------------------- operations
    def enroll(self, actor, student_id, course_id, hold=0.0, steal=False):
        """Register a student for a course (possibly across two nodes).

        hold  - seconds to keep the locks before 2PC (concurrency demo)
        steal - write uncommitted changes to disk early (crash-test UNDO demo)
        """
        target = f"{student_id}->{course_id}"
        request_id, role = self._guarded(actor, "enroll", target,
                                         student_id=student_id,
                                         course_id=course_id if actor in STAFF else None)
        if role is None:
            return {"request_id": request_id, "result": "DENIED"}

        txn_id = self._next("txn", "T")
        course_node = self.locate("Courses", course_id)
        student_node = self.locate("Students", student_id)
        if course_node is None or student_node is None:
            self.audit(request_id, actor, role, "enroll", target, "ABORTED",
                       "unknown student or course (global reference check)")
            return {"request_id": request_id, "result": "ABORTED"}

        participants = [course_node] if course_node is student_node \
            else [course_node, student_node]
        log("COORDINATOR", f"{txn_id} enroll {student_id} ({student_node.name}) "
            f"in {course_id} ({course_node.name}); participants: "
            f"{[p.name for p in participants]}", "bold")
        try:
            for p in participants:
                p.begin(txn_id)

            # ---- growing phase: take every lock before reading or writing
            student_node.lock(txn_id, "Students", student_id, "S")
            course_node.lock(txn_id, "Courses", course_id, "X")
            enroll_key = f"{student_id}:{course_id}"
            student_node.lock(txn_id, "Enrollments", enroll_key, "X")
            log("COORDINATOR", f"{txn_id} growing phase complete (all locks held)")

            # ---- read AFTER the lock is granted: always the latest committed value
            course = course_node.read_row(txn_id, "Courses", course_id)
            log("COORDINATOR", f"{txn_id} reads {course_id}: "
                f"enrolled={course['enrolled']}, capacity={course['capacity']}")
            already = student_node.query(
                "SELECT 1 FROM Enrollments WHERE student_id = ? AND course_id = ?",
                (student_id, course_id))

            # ---- consistency: business rules before any write
            if already:
                raise TxnAborted(f"{student_id} is already enrolled in {course_id}")
            if course["enrolled"] >= course["capacity"]:
                raise TxnAborted(f"invariant: no free seats in {course_id} "
                                 f"({course['enrolled']}/{course['capacity']})")

            if hold:
                log("COORDINATOR", f"{txn_id} holds its locks for {hold}s ...")
                time.sleep(hold)

            new_course = dict(course, enrolled=course["enrolled"] + 1)
            course_node.write(txn_id, "Courses", course_id, new_course)
            enroll_id = f"E-{txn_id}"
            student_node.write(txn_id, "Enrollments", enroll_id, {
                "enroll_id": enroll_id, "student_id": student_id,
                "course_id": course_id,
                "enrolled_at": time.strftime("%Y-%m-%d %H:%M:%S"),
            })

            if steal:
                for p in participants:
                    p.steal_flush(txn_id)
            pause_point("before_prepare")
            crash_point("before_prepare")

            decision, reason = self.two_phase_commit(txn_id, participants)
        except (TxnAborted, LockTimeout, NodeUnavailable) as e:
            log("COORDINATOR", f"{txn_id} ABORT: {e}", "red")
            self._abort_all(txn_id, participants)
            decision, reason = "ABORT", str(e)

        result = "COMMITTED" if decision == "COMMIT" else "ABORTED"
        self.audit(request_id, actor, role, "enroll", target, result,
                   f"{txn_id}: {reason}")
        return {"request_id": request_id, "txn_id": txn_id, "result": result,
                "reason": reason}

    def update_capacity(self, actor, course_id, capacity):
        target = f"{course_id}.capacity={capacity}"
        request_id, role = self._guarded(actor, "update_capacity", target,
                                         course_id=course_id)
        if role is None:
            return {"request_id": request_id, "result": "DENIED"}

        txn_id = self._next("txn", "T")
        node = self.locate("Courses", course_id)
        try:
            node.begin(txn_id)
            node.lock(txn_id, "Courses", course_id, "X")
            course = node.read_row(txn_id, "Courses", course_id)
            if capacity < course["enrolled"]:
                raise TxnAborted(f"invariant: capacity {capacity} < enrolled "
                                 f"{course['enrolled']}")
            node.write(txn_id, "Courses", course_id, dict(course, capacity=capacity))
            decision, reason = self.two_phase_commit(txn_id, [node])
        except (TxnAborted, LockTimeout, NodeUnavailable) as e:
            self._abort_all(txn_id, [node])
            decision, reason = "ABORT", str(e)

        result = "COMMITTED" if decision == "COMMIT" else "ABORTED"
        self.audit(request_id, actor, role, "update_capacity", target, result,
                   f"{txn_id}: {reason}")
        return {"request_id": request_id, "txn_id": txn_id, "result": result}

    def view_enrollments(self, actor, student_id):
        request_id, role = self._guarded(actor, "view_enrollments", student_id,
                                         student_id=student_id)
        if role is None:
            return {"request_id": request_id, "result": "DENIED", "rows": []}
        node = self.locate("Students", student_id)
        rows = node.query("SELECT enroll_id, course_id, enrolled_at FROM Enrollments "
                          "WHERE student_id = ? ORDER BY enroll_id", (student_id,))
        self.audit(request_id, actor, role, "view_enrollments", student_id, "OK",
                   f"{len(rows)} row(s) returned from {node.name}")
        return {"request_id": request_id, "result": "OK", "rows": rows}
