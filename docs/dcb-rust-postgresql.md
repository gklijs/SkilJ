# Dynamic Consistency Boundaries (DCB) in Rust on PostgreSQL

Enforcing an invariant that spans two entities usually forces a choice between
oversized aggregates and distributed sagas. SkilJ implements **Dynamic
Consistency Boundaries (DCB)** directly on PostgreSQL 15–19 so one command
checks the exact tagged events it needs — across multiple entities in one
bounded context — in a single atomic decision.

This is a pre-selection overview. For the complete runnable example and
database-backed race test, see [Check two entities in one decision](courses-dcb.md).

## Why multi-entity invariants strain fixed aggregates

Consider course enrollment with two rules:

1. A course cannot exceed its `capacity`.
2. A student cannot hold more than three active courses.

In a fixed stream-per-aggregate store, `Course` and `Student` are separate
aggregates. No single stream sees both facts at once, so you end up reserving
a seat on `Course`, checking `Student`, and compensating if the second step
fails — introducing intermediate states, extra writes, and saga bookkeeping.

## How tag-union consistency queries work

In SkilJ, events and commands carry **tags** derived from payload fields via
`TagMapping::new(key, field)`. A command reads the **union** of the histories
matching its query — not an intersection requiring every tag on every event.

With `student_and_course_tags()` returning `student` and `course`, enrolling
`alice` in `rust` returns:

- `CourseOpened` for `rust` (matched `course: rust`),
- `StudentEnrolled` for `bob` in `rust` (matched `course: rust`), and
- `StudentEnrolled` for `alice` in `databases` (matched `student: alice`),

while excluding `bob` in `databases`. Because the slice is a union, each fold
in `decide()` filters by its own payload ID (`course_id` or `student_id`).

Commands narrow what they read and conflict with using `QueryItemMapping`:

- **Default (`tag_mappings()`):** reads every event matching any tag mapped
  on the command (used by `EnrollStudentInCourse`).
- **Scoped + latest:** `QueryItemMapping::types(&["CourseOpened"]).tagged(course_tag()).latest()`
  (used by `OpenCourse`, so concurrent enrollments carrying the `course` tag
  do not conflict with the opening check).
- **Snapshot item:** `QueryItemMapping::snapshot::<S>(field)` folds a stored
  `Snapshot` plus only the events since its position instead of replaying a
  long history.
- **No history:** `QueryItemMapping::nothing()` declares that `decide()` needs
  only the command payload, so it reads no events and never conflicts.

## How PostgreSQL serializes decisions

Within one bounded context, SkilJ preserves both DCB consistency and gapless
per-context sequence numbers through four mechanisms:

1. **Pre-lock read and group-commit batch lock.** Callers read candidate
   events before acquiring the lock. Concurrent callers queue behind one
   bounded-context row lock; a batch leader takes the lock once, decides and
   persists the queued commands, and commits once.
2. **In-lock re-check from where the read ended.** Inside the lock, SkilJ
   re-checks only events committed since the pre-lock read
   ([`docs/architecture.md` §178](architecture.md#command-recheck-position)).
   If nothing changed for the command's query, it proceeds directly to persist.
3. **Interned tag index, no GIN index.** Tag reads go through `event_tags`
   backed by an interned dictionary (`event_tag_values` and `event_tag_refs`)
   rather than a GIN index on `events.tags`
   ([§210](architecture.md#tag-reads-without-gin),
   [§232](architecture.md#interned-tags)). On PostgreSQL 19, the tag trigger
   resolves IDs in one `INSERT ... ON CONFLICT DO SELECT`
   ([postgres compatibility](postgres-compatibility.md#what-runs-differently-on-19)).
4. **Post-commit `NOTIFY`.** Cross-instance `skilj_events` notifications are
   sent after the write commits from a per-instance task so separate bounded
   contexts do not contend on PostgreSQL's database-wide notify lock
   ([§278](architecture.md#issue-275-performance-optimizations)).

## Contention, throughput, and cross-context boundaries

- **Throughput is per bounded context.** Commands for the same bounded context
  serialize through one row lock with group-commit batching. Measured
  single-caller and hot-key rates are in the hundreds per second per context,
  reaching the low thousands per second only for spread keys or no-history
  commands under high concurrency in in-process runs without fsync. Separate
  bounded contexts scale independently; see
  [performance and tuning](performance.md) for full tables, durable fsync
  numbers, and snapshot/`nothing()` levers.
- **No transaction across bounded contexts or external services.** A DCB
  decision is atomic inside one bounded context only. Use
  `CrossContextRoute` for eventual handoff between bounded contexts inside the
  same process, or [Temporal](temporal-integration.md) for long-running
  workflows coordinating external side effects.

## Minimal Rust snippet

Excerpted from [`skilj-demo/src/courses.rs`](../skilj-demo/src/courses.rs):

```rust
fn course_tag() -> Vec<TagMapping> {
    vec![TagMapping::new("course", "course_id")]
}

fn student_and_course_tags() -> Vec<TagMapping> {
    vec![
        TagMapping::new("student", "student_id"),
        TagMapping::new("course", "course_id"),
    ]
}

#[auto_register(BOUNDED_CONTEXT)]
impl CommandType for OpenCourse {
    type Payload = OpenCoursePayload;
    type Event = CoursesEvent;
    const NAME: &'static str = "OpenCourse";
    fn tag_mappings() -> Vec<TagMapping> {
        course_tag()
    }
    fn consistency_query() -> Vec<QueryItemMapping> {
        vec![QueryItemMapping::types(&["CourseOpened"])
            .tagged(course_tag())
            .latest()]
    }
    fn decide(payload: &Self::Payload, matching_events: &[Self::Event]) -> CommandDecision {
        // Checks capacity > 0 and that no CourseOpened exists yet.
        /* ... */
    }
}

#[auto_register(BOUNDED_CONTEXT)]
impl CommandType for EnrollStudentInCourse {
    type Payload = EnrollStudentInCoursePayload;
    type Event = CoursesEvent;
    const NAME: &'static str = "EnrollStudentInCourse";
    fn tag_mappings() -> Vec<TagMapping> {
        student_and_course_tags()
    }
    // Default consistency_query() reads the union of student and course tags.
    fn decide(payload: &Self::Payload, matching_events: &[Self::Event]) -> CommandDecision {
        // Filters matching_events by course_id and student_id, checking
        // course_not_found, already_enrolled, course_full, and
        // student_course_limit_reached.
        /* ... */
    }
}
```

## Equivalent `.skilj.toml` declaration

The same event and command types can be declared in `.skilj.toml` for
`skilj-codegen` (every `decide_*` function stays hand-written Rust):

```toml
bounded_context = "courses"

[[event_type]]
name = "CourseOpened"
fields = [
    { name = "course_id", type = "string" },
    { name = "capacity", type = "i64" },
]
tags = { course = "course_id" }

[[event_type]]
name = "StudentEnrolled"
fields = [
    { name = "student_id", type = "string" },
    { name = "course_id", type = "string" },
]
tags = { student = "student_id", course = "course_id" }

[[command_type]]
name = "OpenCourse"
fields = [
    { name = "course_id", type = "string" },
    { name = "capacity", type = "i64" },
]
tags = { course = "course_id" }

[[command_type.query]]
event_types = ["CourseOpened"]
tags = ["course"]
latest = 1

[[command_type]]
name = "EnrollStudentInCourse"
fields = [
    { name = "student_id", type = "string" },
    { name = "course_id", type = "string" },
]
tags = { student = "student_id", course = "course_id" }
```

## Next step

Walk through the full tested domain and run the database-backed race test
(`concurrent_enrollments_for_the_last_seat_are_serialized_correctly`) in
[Check two entities in one decision](courses-dcb.md):

```sh
cargo test -p skilj-demo --test courses -- --nocapture
```
