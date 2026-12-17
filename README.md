# Distributed Course Registration — Mini DDBMS

Course project for **Distributed Database Management Systems**.
A small distributed database for university course registration, built from
scratch in Python + SQLite to demonstrate fragmentation, replication,
2PC, 2PL, WAL and crash recovery.

## Architecture

| Node | Role | Data |
|------|------|------|
| `Node_A` | Primary | Horizontal fragment `faculty = 'CS'` |
| `Node_B` | Primary | Horizontal fragment `faculty = 'BUS'` |
| `Replica_A` | Read replica | Asynchronous copy of `Node_A` |
| `Coordinator` | Transaction manager | 2PC decisions, audit log |

### Schema (same on both primaries)

- `Students(student_id PK, name, faculty)`
- `Courses(course_id PK, title, faculty, capacity, enrolled)` —
  invariant `0 <= enrolled <= capacity`
- `Enrollments(enroll_id PK, student_id FK -> Students, course_id, enrolled_at)`

Fragmentation:

- `Students` and `Courses` — **primary horizontal fragmentation** by `faculty`.
  Each node enforces its own predicate with a `CHECK`, so fragments are disjoint.
- `Enrollments` — **derived horizontal fragmentation**: an enrollment is stored
  on the node of its *student*. `course_id` may point to a course on the other
  node, so this reference is a *global* integrity constraint checked by the
  coordinator (SQLite cannot enforce a foreign key across databases).

## Usage

```bash
python3 seed.py      # create node databases with sample data (resets everything)
```

No third-party packages are required (Python 3.10+).

## Roadmap

- [x] Schema (DDL) and sample data (DML), fragmentation
- [x] Node storage with write-ahead log (WAL)
- [x] Lock manager: S/X locks, strict 2PL
- [x] Coordinator: two-phase commit, RBAC, audit log
- [x] Read replica with staleness detection
- [x] Distributed queries (JOIN, global aggregation)
- [ ] Crash test: REDO / UNDO recovery
- [ ] Demo script and presentation material
