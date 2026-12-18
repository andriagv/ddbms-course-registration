"""Run every scenario of the project, step by step.

    python3 demo.py          # all scenarios
    python3 demo.py 5        # only scenario 5 (after a fresh seed)
"""

import subprocess
import sys
import threading

import queries
from coordinator import Coordinator, make_nodes
from replica import Replica, StaleRead
from util import BASE_DIR, color, header, log


def table(rows, columns=None):
    if not rows:
        print("  (no rows)")
        return
    columns = columns or list(rows[0])
    widths = {c: max(len(str(c)), *(len(str(r[c])) for r in rows)) for c in columns}
    print("  " + "  ".join(str(c).ljust(widths[c]) for c in columns))
    print("  " + "  ".join("-" * widths[c] for c in columns))
    for r in rows:
        print("  " + "  ".join(str(r[c]).ljust(widths[c]) for c in columns))


def courses(coord):
    rows = []
    for node in coord.nodes.values():
        for r in node.query("SELECT course_id, title, capacity, enrolled FROM Courses"):
            rows.append({"node": node.name, **r, "free": r["capacity"] - r["enrolled"]})
    table(rows)


def reseed():
    subprocess.run([sys.executable, f"{BASE_DIR}/seed.py"], check=True,
                   stdout=subprocess.DEVNULL)


# --------------------------------------------------------------- scenarios
def s1_fragmentation(coord):
    header("1. Horizontal fragmentation (disjoint) + replica")
    for name, node in coord.nodes.items():
        counts = {t: node.query(f"SELECT COUNT(*) AS n FROM {t}")[0]["n"]
                  for t in ("Students", "Courses", "Enrollments")}
        print(f"  {name}: fragment faculty='{node.fragment()}'  {counts}  "
              f"data_version=v{node.data_version()}")
    print("  Replica_A: asynchronous copy of Node_A")
    a = {r["student_id"] for r in coord.nodes["Node_A"].query("SELECT student_id FROM Students")}
    b = {r["student_id"] for r in coord.nodes["Node_B"].query("SELECT student_id FROM Students")}
    print(f"  Disjointness check: Node_A ∩ Node_B Students = {a & b or 'empty set'}")


def s2_join(coord):
    header("2. Distributed query 1: JOIN (Enrollments ⋈ Students ⋈ Courses)")
    table(queries.enrollment_report())


def s3_aggregation(coord):
    header("3. Distributed query 2: global aggregation with UNION ALL")
    table(queries.enrollments_per_course())
    totals = queries.seat_totals()
    print(f"\n  Global seats: {totals}")
    naive = queries.naive_total_with_replica()
    print(f"  Correct total enrolled (primaries only): {totals['taken']}")
    print(color(f"  WRONG total if the replica were added:  {naive} "
                f"(Node_A counted twice) -> replica is excluded", "yellow"))


def s4_rbac(coord):
    header("4. Security: RBAC with scope + audit log")
    print(color("  Student S101 - allowed: view own enrollments", "bold"))
    table(coord.view_enrollments("S101", "S101")["rows"])
    print(color("  Student S101 - forbidden: view another student's enrollments", "bold"))
    coord.view_enrollments("S101", "S001")
    print(color("  Student S101 - forbidden: change course capacity", "bold"))
    coord.update_capacity("S101", "CS101", 10)
    print(color("  Registrar REG_CS - allowed: change capacity of CS101 (own faculty)", "bold"))
    coord.update_capacity("REG_CS", "CS101", 4)
    print(color("  Registrar REG_CS - forbidden: change capacity of BUS101 "
                "(other faculty)", "bold"))
    coord.update_capacity("REG_CS", "BUS101", 10)
    print(color("  Registrar REG_CS - forbidden: delete the audit log", "bold"))
    conn = coord._db()
    try:
        conn.execute("DELETE FROM AuditLog")
    except Exception as e:
        log("AUDIT", f"DELETE refused by database trigger: {e}", "red")
    finally:
        conn.close()


def s5_2pc_commit(coord):
    header("5. Atomicity: 2PC across two nodes -> COMMIT")
    print("  S103 (BUS student, Node_B) enrolls in CS101 (CS course, Node_A):")
    print("  Node_A: Courses.enrolled + 1     Node_B: INSERT Enrollments\n")
    coord.enroll("S103", "S103", "CS101")
    courses(coord)


def s6_2pc_abort(coord):
    header("6. Atomicity: one participant fails -> ABORT on both nodes")
    node_b = coord.nodes["Node_B"]
    print("  6a. Node_B votes NO\n")
    node_b.fail_mode = "vote_no"
    coord.enroll("S102", "S102", "CS101")
    print("\n  6b. Node_B does not answer (timeout)\n")
    node_b.fail_mode = "timeout"
    coord.enroll("S102", "S102", "CS101")
    node_b.fail_mode = None
    print("\n  CS101 is unchanged on Node_A, no enrollment row on Node_B:")
    courses(coord)
    rows = node_b.query("SELECT * FROM Enrollments WHERE student_id = 'S102' "
                        "AND course_id = 'CS101'")
    print(f"  Node_B enrollments S102->CS101: {len(rows)}")


def s7_consistency(coord):
    header("7. Consistency: business invariant (enrolled <= capacity)")
    print("  BUS201 is full (2/2). S102 tries to enroll:\n")
    coord.enroll("S102", "S102", "BUS201")
    print("\n  Registrar tries to shrink CS101 below its enrollments:\n")
    coord.update_capacity("REG_CS", "CS101", 1)
    courses(coord)


def s8_isolation(coord):
    header("8. Isolation: strict 2PL, S/X locks, re-read after waiting")
    print("  CS201 has 1 free seat. T_first (S003) and T_second (S101) "
          "want it at the same time.")
    print("  T_first holds X(Courses:CS201) for 1.5s; T_second must wait,")
    print("  then re-read 'enrolled' and decide on the NEW committed value.\n")
    results = {}

    def run(name, student, hold):
        results[name] = coord.enroll(student, student, "CS201", hold=hold)

    t1 = threading.Thread(target=run, args=("first", "S003", 1.5))
    t2 = threading.Thread(target=run, args=("second", "S101", 0))
    t1.start()
    threading.Event().wait(0.3)
    t2.start()
    t1.join()
    t2.join()
    print()
    for name in ("first", "second"):
        r = results[name]
        print(f"  {name:<6}: {r['txn_id']} {r['result']}  ({r['reason']})")
    courses(coord)

    print("\n  Shared locks are compatible, exclusive locks are not:\n")
    lm = coord.nodes["Node_A"].locks
    lm.acquire("R1", "Courses:CS101", "S")
    lm.acquire("R2", "Courses:CS101", "S")
    try:
        lm.acquire("W1", "Courses:CS101", "X", timeout=0.5)
    except Exception:
        pass
    lm.release_all("R1")
    lm.release_all("R2")
    lm.release_all("W1")


def s9_replica(coord):
    header("9. Read replica: asynchronous replication and staleness")
    replica = Replica(coord.nodes["Node_A"])
    print("  9a. Read without sync (primary has new commits):")
    table(replica.read_courses()["rows"])
    print("\n  9b. Same read with require_fresh=True:")
    try:
        replica.read_courses(require_fresh=True)
    except StaleRead as e:
        print(color(f"  Refused: {e}", "red"))
    print("\n  9c. After asynchronous sync:")
    replica.sync()
    table(replica.read_courses(require_fresh=True)["rows"])
    print("\n  9d. Primary Node_A is down - freshness cannot be verified:")
    coord.nodes["Node_A"].available = False
    replica.read_courses()
    coord.nodes["Node_A"].available = True


def s10_audit_and_wal(coord):
    header("10. Audit log and the write-ahead log")
    table(coord.audit_rows(), ["request_id", "actor", "role", "action", "target",
                               "result", "reason"])
    print("\n  Last WAL records of Node_A (data/wal_node_a.log):")
    for rec in coord.nodes["Node_A"].read_wal()[-6:]:
        print(color("   " + str(rec), "grey"))
    print("\n  Crash recovery (REDO/UNDO) is shown by: python3 crash_test.py")


SCENARIOS = [s1_fragmentation, s2_join, s3_aggregation, s4_rbac, s5_2pc_commit,
             s6_2pc_abort, s7_consistency, s8_isolation, s9_replica, s10_audit_and_wal]

if __name__ == "__main__":
    reseed()
    coordinator = Coordinator(make_nodes())
    chosen = [int(a) for a in sys.argv[1:]] or range(1, len(SCENARIOS) + 1)
    for i in chosen:
        SCENARIOS[i - 1](coordinator)
    print()
