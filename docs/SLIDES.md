# პრეზენტაციის შინაარსი — Distributed Course Registration

თითო სექცია = ერთი სლაიდი. „ეკრანზე“ — რა ეწეროს სლაიდზე, „ნახაზი“ — რა
დიაგრამა დაიხაზოს, „სათქმელი“ — რას ამბობთ ზეპირად, „დემო“ — რომელი ბრძანება
ან ეკრანის ანაბეჭდი გამოიყენოთ.

---

## სლაიდი 1 — სათაური

**ეკრანზე:** Distributed Course Registration — მცირე განაწილებული მონაცემთა ბაზა.
საგანი: მონაცემთა განაწილებული ბაზები (DDBMS). სტუდენტის სახელი, ჯგუფი, თარიღი.

**სათქმელი:** უნივერსიტეტის კურსებზე რეგისტრაციის სისტემა, რომელიც ნულიდანაა
აწყობილი Python + SQLite-ზე და აჩვენებს ფრაგმენტაციას, რეპლიკაციას, 2PC-ს,
2PL-ს, WAL-ს და ავარიიდან აღდგენას.

---

## სლაიდი 2 — საგნობრივი სფერო და ბიზნეს-წესი

**ეკრანზე:**
- სტუდენტები რეგისტრირდებიან კურსებზე; კურსს აქვს ადგილების ლიმიტი.
- ორი ფაკულტეტი: CS და BUS — თითოეულს საკუთარი სერვერი (კვანძი).
- სტუდენტს შეუძლია სხვა ფაკულტეტის კურსის არჩევა → კვანძთაშორისი ტრანზაქცია.
- **ბიზნეს-ინვარიანტი:** `0 ≤ enrolled ≤ capacity` (თავისუფალი ადგილი ≥ 0).

---

## სლაიდი 3 — ლოგიკური სქემა (ER)

**ნახაზი:**

```mermaid
erDiagram
    Students ||--o{ Enrollments : "student_id (FK, local)"
    Courses  ||--o{ Enrollments : "course_id (global ref)"
    Students {
        TEXT student_id PK
        TEXT name
        TEXT faculty
    }
    Courses {
        TEXT course_id PK
        TEXT title
        TEXT faculty
        INT capacity
        INT enrolled
    }
    Enrollments {
        TEXT enroll_id PK
        TEXT student_id FK
        TEXT course_id
        TEXT enrolled_at
    }
```

**ეკრანზე (შეზღუდვები):** PK სამივე ცხრილში; FK `Enrollments.student_id → Students`;
`CHECK (enrolled >= 0 AND enrolled <= capacity)`; `CHECK (capacity > 0)`;
`UNIQUE (student_id, course_id)`; `CHECK (faculty = '<fragment>')`.

**დემო:** `schema.sql`

---

## სლაიდი 4 — არქიტექტურა და კვანძების განაწილება

**ნახაზი:**

```mermaid
flowchart LR
    Client["Client<br/>Student / Registrar"] --> C["Coordinator<br/>RBAC · 2PC · Audit Log<br/>coordinator.db"]
    C -- "2PC" --> A["Node_A (Primary)<br/>faculty = 'CS'<br/>node_a.db + WAL"]
    C -- "2PC" --> B["Node_B (Primary)<br/>faculty = 'BUS'<br/>node_b.db + WAL"]
    A -. "async log shipping" .-> R["Replica_A (Read Replica)<br/>copy of Node_A<br/>replica_a.db"]
    Client -. "read-only" .-> R
```

**სათქმელი:** ორი Primary ინახავს არაგადაფარვად ფრაგმენტებს, Replica — Node_A-ს
ასინქრონულ ასლს. ყველა ჩაწერა გადის კოორდინატორზე.

---

## სლაიდი 5 — ჰორიზონტალური ფრაგმენტაცია

**ეკრანზე:**
- `Students_A = σ faculty='CS' (Students)`, `Students_B = σ faculty='BUS' (Students)`
- `Courses_A = σ faculty='CS' (Courses)`, `Courses_B = σ faculty='BUS' (Courses)`
- `Enrollments_i = Enrollments ⋉ Students_i` — **derived** ფრაგმენტაცია
- სისრულე: `Students = Students_A ∪ Students_B`;
  არაგადაფარვადობა: `Students_A ∩ Students_B = ∅` — ფიზიკურად აკონტროლებს
  `CHECK (faculty = 'CS')` Node_A-ზე.
- ლოკალური vs გლობალური მთლიანობა: `course_id` შეიძლება სხვა კვანძზე იყოს —
  SQLite ვერ ამოწმებს FK-ს ბაზებს შორის, ამიტომ ამას კოორდინატორი ამოწმებს.

**დემო:** `python3 seed.py` → „Node_A rejects a BUS student“; `python3 demo.py 1`

---

## სლაიდი 6 — განაწილებული მოთხოვნები

**ეკრანზე:** მოთხოვნა 1 (JOIN) და მოთხოვნა 2 (აგრეგაცია) — კოდი `queries.py`-დან:

```sql
SELECT course_id, SUM(cnt) FROM (
  SELECT course_id, COUNT(*) cnt FROM A.Enrollments GROUP BY course_id
  UNION ALL
  SELECT course_id, COUNT(*) cnt FROM B.Enrollments GROUP BY course_id
) GROUP BY course_id;
```

**სათქმელი:** გლობალური ცხრილი = ფრაგმენტების UNION ALL (ფრაგმენტები არ
იკვეთება, ამიტომ UNION-ის დუბლიკატების მოშორება საჭირო არაა). Replica ფრაგმენტი
არ არის — თუ დავამატებთ, Node_A-ს ჩანაწერები ორჯერ დაითვლება: 6-ის ნაცვლად 9.

**დემო:** `python3 demo.py 2 3`

---

## სლაიდი 7 — უსაფრთხოება: RBAC + Audit Log

**ეკრანზე (ცხრილი):**

| როლი | Scope | დაშვებული ✅ | აკრძალული ❌ |
|---|---|---|---|
| Student | მხოლოდ საკუთარი ჩანაწერები | საკუთარი რეგისტრაციების ნახვა | სხვისი რეგისტრაციების ნახვა; capacity-ის შეცვლა |
| Registrar | საკუთარი ფაკულტეტი | CS101-ის capacity-ის შეცვლა (REG_CS) | BUS101-ის შეცვლა (სხვა ფაკულტეტი); Audit Log-ის წაშლა |

Audit Log: `Request_ID, Actor, Role, Action, Target, Result, Reason` —
append-only (UPDATE/DELETE ბლოკავს ტრიგერი).

**დემო:** `python3 demo.py 4` + ბოლოს ცხრილი სცენარ 10-დან.

---

## სლაიდი 8 — Atomicity: Two-Phase Commit

**ნახაზი (sequence diagram):**

```mermaid
sequenceDiagram
    participant C as Coordinator
    participant A as Node_A (Courses)
    participant B as Node_B (Enrollments)
    C->>A: PREPARE T002
    C->>B: PREPARE T002
    A-->>C: YES (PREPARE in WAL)
    B-->>C: YES (PREPARE in WAL)
    Note over C: decision COMMIT -> Decisions table (durable)
    C->>A: COMMIT
    C->>B: COMMIT
    Note over A,B: COMMIT record in WAL, then data, then locks released
```

**სათქმელი:** ერთი NO ან Timeout (1 წამი) → ABORT ორივეზე. გადაწყვეტილება
ჯერ კოორდინატორის ჟურნალში იწერება და მხოლოდ შემდეგ ეგზავნება მონაწილეებს.

**დემო:** `python3 demo.py 5 6` — COMMIT, vote NO და timeout.

---

## სლაიდი 9 — Consistency

**ეკრანზე:**
- ბიზნეს-წესი მოწმდება **ჩაწერამდე**, ჩაკეტვის მიღების შემდეგ წაკითხულ მნიშვნელობაზე.
- PREPARE ფაზაში კვანძი ცვლილებებს „საცდელად“ ასრულებს SQLite ტრანზაქციაში და
  აბრუნებს (rollback) — CHECK / FK / UNIQUE დარღვევა = vote NO.
- მაგალითები: BUS201 სავსეა (2/2) → ABORT; capacity 1 < enrolled 3 → ABORT.

**დემო:** `python3 demo.py 7`

---

## სლაიდი 10 — Isolation: Strict 2PL, S/X ჩაკეტვები

**ნახაზი (დროის ღერძი):**

```
time ─────────────────────────────────────────────────────────────▶
T007 │ X(CS201) ✔  read 1/2  ......hold......  write 2/2  COMMIT  release
T008 │        S(S101) ✔  X(CS201) ✖ WAIT ───────────────────────▶ ✔ re-read 2/2 → ABORT
```

**ეკრანზე:**
- თავსებადობის მატრიცა: S+S ✔, S+X ✖, X+X ✖.
- Growing phase: ყველა ჩაკეტვა იღება ოპერაციის დასაწყისში.
- Shrinking phase: ყველა ჩაკეტვა თავისუფლდება მხოლოდ COMMIT/ABORT-ზე.
- T008 ლოდინის შემდეგ **თავიდან კითხულობს** `enrolled`-ს → ხედავს 2/2-ს → ABORT
  (ბოლო ადგილი ორჯერ არ გაიყიდა — lost update არ ხდება).

**დემო:** `python3 demo.py 8`

---

## სლაიდი 11 — Read Replica და Staleness

**ეკრანზე:**
- რეპლიკაცია ასინქრონულია: `sync()` გადმოაქვს Node_A-ს WAL და ასრულებს მხოლოდ
  COMMIT-ებულ ტრანზაქციებს.
- ყოველი წაკითხვა ადარებს `data_version`-ს:
  - `FRESH` — replica v4 == primary v4
  - `STALE` — „Stale data: replica v1 < primary v4“ (ან უარი, `require_fresh=True`)
  - `UNVERIFIED` — Primary მიუწვდომელია, სიახლე ვერ მოწმდება

**დემო:** `python3 demo.py 9`

---

## სლაიდი 12 — Durability: WAL

**ეკრანზე (WAL ჩანაწერის მაგალითი):**

```json
{"lsn": 21, "txn": "T007", "type": "UPDATE", "table": "Courses", "key": "CS201",
 "before": {"enrolled": 1, ...}, "after": {"enrolled": 2, ...}}
{"lsn": 23, "txn": "T007", "type": "PREPARE"}
{"lsn": 24, "txn": "T007", "type": "COMMIT", "version": 4}
```

- WAL-ის წესი: ჩანაწერი + `fsync` **მანამდე**, სანამ მონაცემი ბაზის ფაილში მოხვდება.
- ტრანზაქცია შენახულად ითვლება მხოლოდ მაშინ, როცა COMMIT ჩანაწერი დისკზეა.
- no-force (COMMIT-ზე მონაცემი შეიძლება ჯერ არ იყოს ფაილში → REDO) და
  steal (დაუდასტურებელი მონაცემი შეიძლება უკვე ფაილში იყოს → UNDO).

---

## სლაიდი 13 — Crash Recovery: REDO / UNDO

**ნახაზი:**

```mermaid
flowchart TD
    S[Restart] --> AN["Analysis: read WAL,<br/>find outcome of each txn"]
    AN --> Q{PREPARE without outcome?}
    Q -- yes --> ASK["Ask coordinator<br/>(Decisions table)"]
    Q -- no --> REDO
    ASK --> REDO["REDO forward:<br/>after-images of COMMITTED txns"]
    REDO --> UNDO["UNDO backward:<br/>before-images of unfinished txns"]
    UNDO --> END["log ABORT for losers;<br/>invariant check"]
```

**ეკრანზე (შედეგები):**

| სცენარი | ავარიის მომენტი | დისკზე ავარიის შემდეგ | აღდგენა |
|---|---|---|---|
| A | COMMIT ჩაიწერა WAL-ში, მონაცემი — არა | enrolled = 2, ჩანაწერი არაა | REDO → 3, ჩანაწერი აღდგა |
| B | steal, PREPARE-მდე | enrolled = 2, ჩანაწერი არის (ბინძური) | UNDO → 1, ჩანაწერი წაიშალა |
| C | კოორდინატორმა COMMIT გადაწყვიტა და მოკვდა | ორივე PREPARED (in doubt) | კოორდინატორს ეკითხება → REDO |

**დემო:** `python3 crash_test.py` (SIGKILL, ავტომატური) ან
`python3 crash_test.py --manual` → Ctrl+C → `python3 recover.py`.

---

## სლაიდი 14 — დასკვნა

**ეკრანზე:**
- ✅ 3 ცხრილი, PK/FK/CHECK, ბიზნეს-ინვარიანტი
- ✅ 2 Primary, disjoint ჰორიზონტალური ფრაგმენტაცია, 1 ასინქრონული Replica + staleness
- ✅ JOIN და UNION ALL აგრეგაცია, double counting-ის გარეშე
- ✅ RBAC 2 როლით + Audit Log
- ✅ ACID: 2PC, ინვარიანტის შემოწმება, Strict 2PL, WAL + REDO/UNDO
- შეზღუდვები: ერთ კომპიუტერზე სიმულაცია; კოორდინატორი — ერთი წერტილი (2PC
  blocking problem); რეპლიკაცია ხელით `sync()`-ით.

---

## ეკრანის ანაბეჭდების სია

1. `python3 seed.py` — ფრაგმენტები და CHECK-ის უარი
2. `python3 demo.py 3` — UNION ALL და 6 vs 9
3. `python3 demo.py 4` — DENIED ხაზები
4. `python3 demo.py 6` — vote NO / TIMEOUT → ABORT
5. `python3 demo.py 8` — WAITS ... after waiting 1.20s ... re-read → ABORT
6. `python3 demo.py 9` — STALE / REFUSED / FRESH / UNVERIFIED
7. `python3 crash_test.py` — exit code -9 და REDO/UNDO ხაზები
8. Audit Log ცხრილი (`python3 demo.py 10`)
