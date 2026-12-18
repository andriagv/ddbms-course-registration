"""Durability test: kill the process in the middle of a transaction, recover.

    python3 crash_test.py           # automatic test, 3 scenarios
    python3 crash_test.py --manual  # you press Ctrl+C yourself, then run recover.py

Each scenario starts a child process that runs one enrollment and is killed
with SIGKILL at a chosen crash point. The parent then shows the database
files exactly as the crash left them, runs recovery and checks the result.

  A. REDO  - crash right after the COMMIT record reached the WAL, before the
             data was written to the database file.
  B. UNDO  - uncommitted changes were already written to the database file
             (steal), then the process died before PREPARE.
  C. 2PC   - the coordinator logged COMMIT and died before telling anyone;
             both participants are in doubt and ask the coordinator.
"""

import os
import subprocess
import sys

from coordinator import Coordinator, make_nodes
from recover import recover_all
from seed import check_global_invariant
from util import BASE_DIR, color, header

SCENARIOS = {
    "A": {"title": "REDO: crash after COMMIT record, before data write",
          "crash_at": "after_commit_record", "student": "S102", "course": "CS101",
          "steal": False, "expect": "committed"},
    "B": {"title": "UNDO: dirty data on disk (steal), crash before PREPARE",
          "crash_at": "before_prepare", "student": "S001", "course": "BUS101",
          "steal": True, "expect": "rolled back"},
    "C": {"title": "2PC: coordinator crash after its COMMIT decision",
          "crash_at": "after_decision", "student": "S003", "course": "BUS101",
          "steal": False, "expect": "committed"},
}


def run_child(key):
    s = SCENARIOS[key]
    Coordinator(make_nodes()).enroll(s["student"], s["student"], s["course"],
                                     steal=s["steal"])


def state(student, course):
    nodes = make_nodes()
    enrolled = None
    found = False
    for node in nodes.values():
        rows = node.query("SELECT enrolled FROM Courses WHERE course_id = ?", (course,))
        if rows:
            enrolled = rows[0]["enrolled"]
        found |= bool(node.query("SELECT 1 FROM Enrollments WHERE student_id = ? "
                                 "AND course_id = ?", (student, course)))
    return enrolled, found


def show_state(label, student, course):
    enrolled, found = state(student, course)
    print(f"  {label:<22} {course}.enrolled = {enrolled}   "
          f"enrollment {student}->{course} on disk: {'YES' if found else 'no'}")
    return enrolled, found


def show_wal_tail():
    for node in make_nodes().values():
        print(f"  {node.name} WAL tail:")
        for rec in node.read_wal()[-4:]:
            extra = f" {rec['table']}[{rec['key']}]" if rec["type"] == "UPDATE" else ""
            print(color(f"    lsn={rec['lsn']:<3} {rec['txn']} {rec['type']}{extra}", "grey"))


def scenario(key):
    s = SCENARIOS[key]
    header(f"Crash scenario {key}. {s['title']}")
    subprocess.run([sys.executable, os.path.join(BASE_DIR, "seed.py")],
                   check=True, stdout=subprocess.DEVNULL)
    before = show_state("Before:", s["student"], s["course"])

    print(f"\n  Starting child process with CRASH_AT={s['crash_at']}\n")
    env = dict(os.environ, CRASH_AT=s["crash_at"])
    child = subprocess.run([sys.executable, __file__, "--child", key], env=env)
    print(color(f"\n  Child process exit code: {child.returncode} "
                f"(-9 = killed by SIGKILL)", "red"))

    print()
    show_state("On disk after crash:", s["student"], s["course"])
    show_wal_tail()

    print()
    recover_all()
    print()
    after = show_state("After recovery:", s["student"], s["course"])
    check_global_invariant()

    if s["expect"] == "committed":
        ok = after == (before[0] + 1, True)
    else:
        ok = after == before
    verdict = f"PASS - transaction {s['expect']}" if ok else "FAIL"
    print(color(f"\n  {verdict}", "green" if ok else "red"))
    return ok


def manual():
    header("Manual crash test: press Ctrl+C while the transaction is open")
    subprocess.run([sys.executable, os.path.join(BASE_DIR, "seed.py")],
                   check=True, stdout=subprocess.DEVNULL)
    show_state("Before:", "S001", "BUS101")
    os.environ["PAUSE_AT"] = "before_prepare"
    try:
        Coordinator(make_nodes()).enroll("S001", "S001", "BUS101", steal=True)
    except KeyboardInterrupt:
        print(color("\n  Process interrupted in the middle of the transaction!", "red"))
        show_state("On disk now:", "S001", "BUS101")
        print("  Now run:  python3 recover.py")
        os._exit(1)        # no cleanup at all, like a real crash


if __name__ == "__main__":
    sys.stdout.reconfigure(line_buffering=True)   # keep parent/child output in order
    if len(sys.argv) == 3 and sys.argv[1] == "--child":
        run_child(sys.argv[2])
    elif "--manual" in sys.argv:
        manual()
    else:
        results = {k: scenario(k) for k in SCENARIOS}
        header("Summary")
        for k, ok in results.items():
            print(f"  {k}. {SCENARIOS[k]['title']:<55} {'PASS' if ok else 'FAIL'}")
        sys.exit(0 if all(results.values()) else 1)
