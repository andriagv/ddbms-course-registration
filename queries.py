"""Distributed queries over the two primary fragments.

A global relation is rebuilt from its disjoint horizontal fragments with
UNION ALL (no duplicates can exist, so UNION's duplicate removal is not needed):

    Students    = Node_A.Students    UNION ALL Node_B.Students
    Courses     = Node_A.Courses     UNION ALL Node_B.Courses
    Enrollments = Node_A.Enrollments UNION ALL Node_B.Enrollments

The read replica is NOT a fragment - it is a copy of Node_A. Including it
would count every Node_A row twice, so global queries read primaries only.
"""

import os
import sqlite3

from util import DATA_DIR

NODE_FILES = {"A": "node_a.db", "B": "node_b.db"}
REPLICA_FILE = "replica_a.db"

# Query 1 - relational JOIN of Enrollments with Students and Courses.
JOIN_SQL = """
WITH Students    AS (SELECT * FROM A.Students    UNION ALL SELECT * FROM B.Students),
     Courses     AS (SELECT * FROM A.Courses     UNION ALL SELECT * FROM B.Courses),
     Enrollments AS (SELECT *, 'Node_A' AS stored_on FROM A.Enrollments
                     UNION ALL
                     SELECT *, 'Node_B' AS stored_on FROM B.Enrollments)
SELECT s.name, s.faculty AS student_faculty,
       c.title, c.faculty AS course_faculty,
       e.stored_on,
       CASE WHEN s.faculty <> c.faculty THEN 'cross-node' ELSE 'local' END AS kind
FROM Enrollments e
JOIN Students s ON s.student_id = e.student_id
JOIN Courses  c ON c.course_id  = e.course_id
ORDER BY c.course_id, s.name
"""

# Query 2 - global aggregation: partial counts per node, combined with UNION ALL.
AGGREGATE_SQL = """
SELECT course_id, SUM(cnt) AS total_enrollments, GROUP_CONCAT(src || ':' || cnt) AS parts
FROM (
    SELECT course_id, COUNT(*) AS cnt, 'Node_A' AS src FROM A.Enrollments GROUP BY course_id
    UNION ALL
    SELECT course_id, COUNT(*) AS cnt, 'Node_B' AS src FROM B.Enrollments GROUP BY course_id
)
GROUP BY course_id
ORDER BY course_id
"""

SEATS_SQL = """
SELECT SUM(capacity) AS seats, SUM(enrolled) AS taken, SUM(capacity - enrolled) AS free
FROM (SELECT capacity, enrolled FROM A.Courses
      UNION ALL
      SELECT capacity, enrolled FROM B.Courses)
"""

# The WRONG way, used only to show what double counting looks like.
NAIVE_WITH_REPLICA_SQL = """
SELECT SUM(enrolled) FROM (
    SELECT enrolled FROM A.Courses UNION ALL
    SELECT enrolled FROM B.Courses UNION ALL
    SELECT enrolled FROM R.Courses)
"""


def _connect(with_replica=False):
    """In-memory connection with every node attached read-only under an alias."""
    conn = sqlite3.connect("file::memory:", uri=True)
    conn.row_factory = sqlite3.Row
    files = dict(NODE_FILES)
    if with_replica:
        files["R"] = REPLICA_FILE
    for alias, name in files.items():
        path = os.path.join(DATA_DIR, name)
        conn.execute(f"ATTACH DATABASE ? AS {alias}", (f"file:{path}?mode=ro",))
    return conn


def _run(sql, with_replica=False):
    conn = _connect(with_replica)
    try:
        return [dict(r) for r in conn.execute(sql)]
    finally:
        conn.close()


def enrollment_report():
    """Query 1: distributed JOIN."""
    return _run(JOIN_SQL)


def enrollments_per_course():
    """Query 2: global aggregation from both primaries (UNION ALL)."""
    return _run(AGGREGATE_SQL)


def seat_totals():
    return _run(SEATS_SQL)[0]


def naive_total_with_replica():
    """Wrong on purpose: replica rows are counted a second time."""
    conn = _connect(with_replica=True)
    try:
        return conn.execute(NAIVE_WITH_REPLICA_SQL).fetchone()[0]
    finally:
        conn.close()
