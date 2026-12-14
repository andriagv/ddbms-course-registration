-- Schema for one primary node.
-- {FRAGMENT} is replaced with the node's faculty ('CS' or 'BUS') by seed.py,
-- so every node physically rejects rows that belong to the other fragment.

PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS Students (
    student_id  TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    faculty     TEXT NOT NULL CHECK (faculty = '{FRAGMENT}')
);

CREATE TABLE IF NOT EXISTS Courses (
    course_id   TEXT PRIMARY KEY,
    title       TEXT NOT NULL,
    faculty     TEXT NOT NULL CHECK (faculty = '{FRAGMENT}'),
    capacity    INTEGER NOT NULL CHECK (capacity > 0),
    enrolled    INTEGER NOT NULL DEFAULT 0,
    -- Business invariant: free seats can never be negative.
    CHECK (enrolled >= 0 AND enrolled <= capacity)
);

-- Derived fragmentation: stored on the node of the student.
CREATE TABLE IF NOT EXISTS Enrollments (
    enroll_id   TEXT PRIMARY KEY,
    student_id  TEXT NOT NULL REFERENCES Students(student_id),
    course_id   TEXT NOT NULL,   -- global reference, checked by the coordinator
    enrolled_at TEXT NOT NULL,
    UNIQUE (student_id, course_id)
);

-- Node metadata: data_version grows by 1 with every committed transaction.
-- The read replica compares its version with the primary to detect staleness.
CREATE TABLE IF NOT EXISTS Meta (
    key         TEXT PRIMARY KEY,
    value       TEXT NOT NULL
);
