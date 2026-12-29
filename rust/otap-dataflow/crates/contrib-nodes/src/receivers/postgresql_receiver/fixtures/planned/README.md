# PostgreSQL plan-and-execute POC

Two one-core Collector pods each claim at most one task. The Kubernetes Lease
selects the planner candidate; only its PostgreSQL epoch can publish or advance
a plan. Executor epochs belong to tasks, not to the planner, so planner loss
does not invalidate an executor or recreate the manifest.

This is **only** for the supplied synthetic fixture. PostgreSQL serializes
fixture writers on a frontier row, commits appended rows and the frontier
together, and prevents the demo roles from writing source data. New commits
cannot introduce keys behind the frontier, even at a tied timestamp. Ordinary
append-only tables, timestamp lag and `MAX(event_ts)` do not provide this
guarantee. Planned mode requires the supplied query, composite key and an
explicitly reserved source ID in the same PostgreSQL database. The source and
coordination credentials are separate; both connections are plaintext in this
disposable demo.

Each plan covers `(committed_key, frozen_high_key]`, capped at 4,096 fixture
rows. A strictly interior timestamp cut splits it into up to two tasks. All
ties at a cut belong to the right task. An executor reads bounded pages with
typed lower and upper SQL binds. After matching downstream ACKs, it commits
task-local cursors; only an empty, exhausted read at that durable cursor can
request completion. PostgreSQL also checks the remaining range is empty.
The planner advances the global cursor and removes the active plan in one
transaction when all its tasks are done. The plan is never recomputed on
takeover. Delivery is at least once, not exactly once.

## Run on a disposable cluster

Use Docker, kind, kubectl, Bash, GNU `date`, and OpenSSL. From
`rust/otap-dataflow` on the planned branch:

```sh
kind create cluster --name otel-leased-poc
docker build --build-context otel-arrow=../../ \
  --build-arg FEATURES=postgresql-leased --build-arg RUSTFLAGS="" \
  -t planned-postgresql:planned .
kind load docker-image --name otel-leased-poc planned-postgresql:planned
cd crates/contrib-nodes/src/receivers/postgresql_receiver/fixtures/planned
export LEASED_DEMO_CONTEXT=kind-otel-leased-poc
bash demo.sh up planned
bash demo.sh state
```

The demo refuses other context names and refuses to reuse an existing
namespace. `down` removes only the demo namespace; deleting the kind cluster
is a separate step. The fixture and sink are ephemeral and not production
storage.

## Exercise failover and the ACK barrier

Use the explicit `--context kind-otel-leased-poc -n otel-leased-poc` on all
kubectl commands. Wait for the stated observable condition with a bounded
deadline instead of relying on fixed sleeps.

1. With the sink holding ACKs, inspect `state`: both tasks should have
   different holders and global `revision = 0`. Match each collector's
   `database_receiver.start` `ownership_generation` to the task generation.
2. Use `bash demo.sh nack`, then `bash demo.sh once`. Check that a retry
   replays a held request and only an ACK advances its task revision. Global
   progress must remain unchanged while any task is unfinished. The
   PostgreSQL protocol test below exercises the stricter case of one
   completed task and one stalled task.
3. Identify the planner by comparing the Kubernetes Lease holder identity
   with the held task owners. Delete that pod with a request held. Its lease
   expiry allows a new planner generation and an executor claim of the
   abandoned task. Check the same plan number and bounds, preserved ACKed
   task cursor, and a distinct task generation. The surviving task does not
   have to be reclaimed.
4. Run `bash demo.sh ack`. Verify both tasks settle, `state.plan_no` clears,
   and `otel_lease.source.cursor_data` reaches the fixture's final key. Try
   `otel_plan.ack_task` using a prior task generation: it returns no row.

For deterministic SQL checks, initialize `fixture.sql` with `DEMO_MODE=planned`
on a fresh PostgreSQL 15 database server. Place `coordination.sql` beside it as
`planned.inc` and `../leased/coordination.sql` as `leased.inc`, and set distinct
`READER_PASSWORD` and `PROGRESS_PASSWORD` values. Before seeding, run
`psql -X -U postgres -d fixture -f protocol_test.sql`. It rolls back its changes.
Then run `psql -X -U postgres -d fixture -f race_test.sql` to check locking with
two real PostgreSQL sessions. The race test requires the `dblink` extension
and commits test data, so discard that PostgreSQL instance afterwards.

## Compare with the leased single stream

Build the same way from layer 1 commit
`8183aa6e8edf314c55b224788bfb2de28e033d41`, but tag and load
`planned-postgresql:leased`. From this branch's demo directory, run:

```sh
bash demo.sh up leased 4096
bash demo.sh bench
bash demo.sh down
bash demo.sh up planned 4096
bash demo.sh bench
bash demo.sh down
```

Run both modes on the same host and compare repeated fresh runs. Both share the
same fixture, page and catch-up settings, sink and pod allocations. Timing
starts with initial requests already held at the sink and ends at the durable
final key. It includes the ACK release command and cursor sampling (250 ms plus
command round-trip), not image start or first-page discovery. PostgreSQL
database counters are approximate, include the polling harness, and can lag
active backends; capture them alongside elapsed time instead of interpreting
elapsed time alone. There is no Kubernetes throughput result for this branch
yet.
