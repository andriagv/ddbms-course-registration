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
python3 seed.py               # create node databases (resets everything)
python3 demo.py               # run all 10 scenarios
python3 demo.py 8             # run one scenario (here: 2PL)
python3 crash_test.py         # kill the process mid-transaction, recover
python3 crash_test.py --manual   # press Ctrl+C yourself ...
python3 recover.py            # ... then recover from the WAL
```

No third-party packages are required (Python 3.10+).

## Files

| File | Purpose |
|------|---------|
| `schema.sql` | DDL for one primary node |
| `seed.py` | Creates the nodes and the replica, loads sample data |
| `util.py` | Console output, crash injection |
| `lock_manager.py` | S/X locks, strict two-phase locking |
| `node.py` | Primary node: SQLite + WAL, 2PC participant, recovery |
| `coordinator.py` | 2PC coordinator, RBAC, audit log |
| `replica.py` | Asynchronous read replica, staleness detection |
| `queries.py` | Distributed JOIN and UNION ALL aggregation |
| `demo.py` | All scenarios, step by step |
| `crash_test.py` / `recover.py` | Durability test: REDO / UNDO |
| `docs/SLIDES.md` | Presentation content and diagrams |

## Roadmap

- [x] Schema (DDL) and sample data (DML), fragmentation
- [x] Node storage with write-ahead log (WAL)
- [x] Lock manager: S/X locks, strict 2PL
- [x] Coordinator: two-phase commit, RBAC, audit log
- [x] Read replica with staleness detection
- [x] Distributed queries (JOIN, global aggregation)
- [x] Crash test: REDO / UNDO recovery
- [x] Demo script and presentation material
