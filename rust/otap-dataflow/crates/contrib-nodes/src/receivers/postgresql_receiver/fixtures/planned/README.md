# PostgreSQL plan-and-execute POC

Two one-core Collector pods each claim at most one task at a time. The
`kubernetes_lease` extension elects the planner on a subordinate lease key
excluded from source balancing. Only a confirmed candidate with a PostgreSQL
planner epoch can publish or advance a plan. Executor epochs belong to tasks,
so planner loss neither invalidates an executor nor recreates the manifest.
Abrupt shutdown leaves planner ownership to expire.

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
rows. The `even_timestamp` strategy computes deduplicated strictly interior
cuts in PostgreSQL microseconds. All ties at a cut belong to the right task.
An executor reads bounded pages with
typed lower and upper SQL binds. After matching downstream ACKs, it commits
task-local cursors; only an empty, exhausted read at that durable cursor can
request completion. PostgreSQL also checks the remaining range is empty.
The planner advances the global cursor and removes the active plan in one
transaction when all its tasks are done. Committing removes the completed
manifest and task state; there is no unbounded plan history. Takeover resumes
the same published manifest. Delivery is at least once, not exactly once.

## Settings and RFC scope

The receiver binds `capabilities.lease_provider` to the Kubernetes extension.
Under the receiver's `config`, use:

```yaml
planning:
  enabled: true
  interval: 2s
  minimum_tasks: 2
  maximum_tasks: 4
  tasks_per_executor: 2
  upper_bound_lag: 30s
  strategy:
    type: even_timestamp
  balance_acquisition: true
  plan_store:
    plaintext_coordination_dsn_env: PROGRESS_DSN
```

`planning.enabled` defaults to `false`. Planning uses `planning.plan_store`
instead of the leased-single `progress_store` and requires a new explicitly
bootstrapped source row. The planning interval gates new windows, not lease
renewal or committing a fully settled window. Lag filters eligible fixture
keys against database time; it is not a substitute for the sealed frontier.
Fresh membership determines fan-out up to `maximum_tasks` (at most 64);
missing or stale membership uses `minimum_tasks`. Actual task count may be
lower after cut deduplication.

PostgreSQL supplies the transactional PlanStore and task leases instead of
filesystem CAS or a second Kubernetes lease for every task. Each `(source,
plan, slot)` has a durable cursor and an exact, non-reusable task generation;
claims, renewals, completions and ACK writes use that store's locks and
database clock. With advisory balancing enabled and fresh membership, a
worker that reaches its share of a plan briefly defers new claims for peers.
It never surrenders in-flight work. Stale or disabled membership bypasses
defer; even with a fresh view, the defer expires after two seconds. This is a
one-core-per-replica POC; local multicore `WorkCoordinator`, other source
adapters, and the RFC's full planner and task metrics are follow-ups.

## Run on a disposable cluster

Use Docker, kind, kubectl, Bash, GNU `date`, and OpenSSL. From
`rust/otap-dataflow` on the planned branch:

```sh
demo_dir=$(mktemp -d)
export KUBECONFIG="$demo_dir/kubeconfig"
kind create cluster --name otel-leased-poc --image kindest/node:v1.33.1
docker build --build-context otel-arrow=../../ \
  --build-arg FEATURES=postgresql-leased,kubernetes-lease --build-arg RUSTFLAGS="" \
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

For Podman, follow the [leased demo's Podman steps](../leased/README.md#podman-alternative)
from the planned branch, using the `planned-postgresql:planned` image tag.

## Exercise failover and the ACK barrier

Use the explicit `--context kind-otel-leased-poc -n otel-leased-poc` on all
kubectl commands. Wait for the stated observable condition with a bounded
deadline instead of relying on fixed sleeps.

1. With the sink holding ACKs, inspect `state`: both tasks should have
   different holders and global `revision = 0`. Match each collector's
   `database_receiver.start` `ownership_generation` to the task generation.
2. Use `bash demo.sh nack`, then `bash demo.sh once "$pod"` for one of the
   collector pods holding a task. Check that a retry replays a held request
   and only the targeted pod's task revision advances. Global
   progress must remain unchanged while any task is unfinished. The
   PostgreSQL protocol test below exercises the stricter case of one
   completed task and one stalled task.
3. Identify the planner using the `postgresql.planner_acquired` log and match
   its generation against `otel_lease.source`. Delete that pod with a held
   request. Its lease
   expiry allows a new planner generation and an executor claim of the
   abandoned task. Check the same plan number and bounds, preserved ACKed
   task cursor, and a distinct task generation. The surviving task does not
   have to be reclaimed.
4. Run `bash demo.sh ack`. Verify all tasks settle, `state.plan_no` clears,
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
`55896ee1c0b556e93f419436f5714626423fa5a4`, but tag and load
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
