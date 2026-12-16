"""Create the node databases and load sample data.

Node_A  -> data/node_a.db    (fragment faculty = 'CS')
Node_B  -> data/node_b.db    (fragment faculty = 'BUS')
Replica -> data/replica_a.db (initial copy of Node_A)

Running it again resets everything: databases, WAL files and the
coordinator's audit log / 2PC decisions.
"""

import os
import sqlite3

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")

NODES = {
    "Node_A": {"path": os.path.join(DATA_DIR, "node_a.db"), "fragment": "CS"},
    "Node_B": {"path": os.path.join(DATA_DIR, "node_b.db"), "fragment": "BUS"},
}
REPLICA_PATH = os.path.join(DATA_DIR, "replica_a.db")
RESET_FILES = ["wal_node_a.log", "wal_node_b.log", "coordinator.db"]

# ---------------------------------------------------------------------------
# Global sample data. Each row is routed to a node by its fragment predicate.
# ---------------------------------------------------------------------------
STUDENTS = [
    ("S001", "Nino Beridze", "CS"),
    ("S002", "Giorgi Kapanadze", "CS"),
    ("S003", "Luka Maisuradze", "CS"),
    ("S101", "Mariam Lomidze", "BUS"),
    ("S102", "Davit Gelashvili", "BUS"),
    ("S103", "Ana Tsiklauri", "BUS"),
]

# (course_id, title, faculty, capacity)  -- enrolled is computed below
COURSES = [
    ("CS101", "Databases", "CS", 3),
    ("CS201", "Distributed Systems", "CS", 2),   # 1 seat left -> 2PL demo
    ("BUS101", "Accounting", "BUS", 3),
    ("BUS201", "Marketing", "BUS", 2),           # full -> consistency demo
]

# (enroll_id, student_id, course_id, enrolled_at)
ENROLLMENTS = [
    ("E001", "S001", "CS101", "2026-09-01 10:00"),
    ("E002", "S101", "CS101", "2026-09-01 10:05"),   # cross-node enrollment
    ("E003", "S002", "CS201", "2026-09-01 11:00"),
    ("E004", "S102", "BUS101", "2026-09-02 09:30"),
    ("E005", "S101", "BUS201", "2026-09-02 09:40"),
    ("E006", "S103", "BUS201", "2026-09-02 09:45"),
]


def faculty_of_student(student_id):
    return next(s[2] for s in STUDENTS if s[0] == student_id)


def node_for_faculty(faculty):
    return next(name for name, n in NODES.items() if n["fragment"] == faculty)


def create_node(name, path, fragment):
    if os.path.exists(path):
        os.remove(path)
    with open(os.path.join(BASE_DIR, "schema.sql"), encoding="utf-8") as f:
        ddl = f.read().replace("{FRAGMENT}", fragment)

    conn = sqlite3.connect(path)
    conn.executescript(ddl)
    conn.execute("PRAGMA foreign_keys = ON")

    students = [s for s in STUDENTS if s[2] == fragment]
    courses = [c for c in COURSES if c[2] == fragment]
    # Derived fragmentation: enrollment goes where its student lives.
    enrollments = [e for e in ENROLLMENTS if faculty_of_student(e[1]) == fragment]

    conn.executemany("INSERT INTO Students VALUES (?, ?, ?)", students)
    for course_id, title, faculty, capacity in courses:
        enrolled = sum(1 for e in ENROLLMENTS if e[2] == course_id)
        conn.execute(
            "INSERT INTO Courses VALUES (?, ?, ?, ?, ?)",
            (course_id, title, faculty, capacity, enrolled),
        )
    conn.executemany("INSERT INTO Enrollments VALUES (?, ?, ?, ?)", enrollments)
    conn.execute("INSERT INTO Meta VALUES ('node_name', ?)", (name,))
    conn.execute("INSERT INTO Meta VALUES ('fragment', ?)", (fragment,))
    conn.execute("INSERT INTO Meta VALUES ('data_version', '1')")
    conn.commit()
    conn.close()
    print(f"[{name}] fragment faculty='{fragment}': "
          f"{len(students)} students, {len(courses)} courses, "
          f"{len(enrollments)} enrollments")


def create_replica():
    """Initial full copy of Node_A (later kept in sync asynchronously)."""
    if os.path.exists(REPLICA_PATH):
        os.remove(REPLICA_PATH)
    src = sqlite3.connect(NODES["Node_A"]["path"])
    dst = sqlite3.connect(REPLICA_PATH)
    src.backup(dst)
    dst.execute("UPDATE Meta SET value = 'Replica_A' WHERE key = 'node_name'")
    dst.execute("INSERT INTO Meta VALUES ('last_applied_lsn', '0')")
    dst.commit()
    src.close()
    dst.close()
    print("[Replica_A] initial copy of Node_A, data_version = 1")


def check_fragment_constraint():
    """Show that Node_A rejects a row that belongs to Node_B's fragment."""
    conn = sqlite3.connect(NODES["Node_A"]["path"])
    try:
        conn.execute("INSERT INTO Students VALUES ('S999', 'Test', 'BUS')")
        print("  ERROR: Node_A accepted a BUS student")
    except sqlite3.IntegrityError as e:
        print(f"  OK: Node_A rejects a BUS student ({e})")
    finally:
        conn.close()


def check_global_invariant():
    """Courses.enrolled must equal the number of enrollments on ALL nodes."""
    counts = {}
    courses = {}
    for node in NODES.values():
        conn = sqlite3.connect(node["path"])
        for course_id, n in conn.execute(
                "SELECT course_id, COUNT(*) FROM Enrollments GROUP BY course_id"):
            counts[course_id] = counts.get(course_id, 0) + n
        for course_id, capacity, enrolled in conn.execute(
                "SELECT course_id, capacity, enrolled FROM Courses"):
            courses[course_id] = (capacity, enrolled)
        conn.close()

    for course_id, (capacity, enrolled) in sorted(courses.items()):
        actual = counts.get(course_id, 0)
        status = "OK" if actual == enrolled <= capacity else "VIOLATION"
        print(f"  {status}: {course_id} enrolled={enrolled} "
              f"actual={actual} capacity={capacity}")


if __name__ == "__main__":
    os.makedirs(DATA_DIR, exist_ok=True)
    for name in RESET_FILES:
        path = os.path.join(DATA_DIR, name)
        if os.path.exists(path):
            os.remove(path)
    for name, node in NODES.items():
        create_node(name, node["path"], node["fragment"])
    create_replica()
    print("\nFragment constraint check:")
    check_fragment_constraint()
    print("\nGlobal invariant check (enrolled == enrollments on all nodes):")
    check_global_invariant()
