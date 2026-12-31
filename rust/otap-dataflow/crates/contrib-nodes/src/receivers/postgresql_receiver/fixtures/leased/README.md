# Leased PostgreSQL receiver POC

This disposable demo runs two single-core collectors against one synthetic
append-only source. The Kubernetes Lease selects a candidate; the `progress`
database alone grants generations and serializes takeovers and ACK commits.
The source connection remains read-only. The coordination role can execute
the four functions but cannot update tables directly.

## Run on a disposable cluster

From `rust/otap-dataflow`, using Docker, kind, kubectl, and OpenSSL:

```sh
demo_dir=$(mktemp -d)
export KUBECONFIG="$demo_dir/kubeconfig"
kind create cluster --name otel-leased-poc --image kindest/node:v1.33.1
docker build --build-context otel-arrow=../../ \
  --build-arg FEATURES=postgresql-leased,kubernetes-lease --build-arg RUSTFLAGS="" \
  -t leased-postgresql:poc .
kind load docker-image --name otel-leased-poc leased-postgresql:poc
cd crates/contrib-nodes/src/receivers/postgresql_receiver/fixtures/leased
export LEASED_DEMO_CONTEXT=kind-otel-leased-poc
bash demo.sh up
bash demo.sh state
```

Use only an isolated cluster. Both PostgreSQL connections are plaintext in
this demo, all credentials are disposable, PostgreSQL uses ephemeral storage,
and the sink logs request digests rather than durably storing telemetry.
The administrative endpoints and signal sidecars are for local fault testing.

### Podman alternative

With the [kind Podman provider](https://kind.sigs.k8s.io/docs/user/rootless/),
set `KIND_EXPERIMENTAL_PROVIDER=podman` before cluster creation and use
the same Podman endpoint for image commands and kind. Keep `KUBECONFIG`
pointed at the temporary file above. From `rust/otap-dataflow` on a Linux
build host (or in a Linux build container), compile only the demo features:

```sh
CARGO_PROFILE_DEV_DEBUG=0 cargo build --locked --no-default-features \
  --features core-nodes,postgresql-leased,kubernetes-lease,crypto-ring \
  --bin df_engine
mkdir "$demo_dir/runtime"
cp target/debug/df_engine "$demo_dir/runtime/df_engine"
runtime=crates/contrib-nodes/src/receivers/postgresql_receiver/fixtures/leased/Containerfile.runtime
podman build -f "$runtime" -t docker.io/library/leased-postgresql:poc \
  "$demo_dir/runtime"
podman save --format docker-archive -o "$demo_dir/image.tar" leased-postgresql:poc
kind load image-archive --name otel-leased-poc "$demo_dir/image.tar"
```

Run `demo.sh up` only after importing the image. The Collector uses `Never`
as its pull policy. The runtime image needs CA roots even though the demo
uses plaintext OTLP and PostgreSQL: the HTTP exporter initializes a TLS
client, and the Kubernetes API is HTTPS.

## Fault checks

Use `kubectl --context kind-otel-leased-poc -n otel-leased-poc` for each
`kubectl` command below. Wait for each described state, with a 90-second
deadline, instead of assuming fixed sleeps imply a transition.

1. **Standby:** With the sink initially holding ACKs, confirm two ready
   collector pods and one `database_receiver.start` log with a generation.
   The other logs `database_receiver.standby` with no start/source query.
   `bash demo.sh state` shows one held source row and `revision = 0`.
2. **NACK and replay:** Run `bash demo.sh nack`. Wait for
   `database_receiver.page_nacked`, a repeated sink request digest, and
   `revision = 0`. Run `bash demo.sh once` and wait for `revision = 1`.
   The sink then holds the next request automatically.
3. **Pod loss:** Identify the active pod from `database_receiver.start`
   and the current durable generation. Delete that pod while a request is
   held. Wait for a greater generation. The successor's start revision must
   equal the durable revision observed after the delete. Use
   `bash demo.sh once "$successor"` so a request still held for the deleted
   pod cannot consume the ACK. The successor's revision must advance from
   the previous value rather than reset to zero.
4. **Paused worker:** With another request held, stop only the active
   collector's process from that pod's test sidecar:

   ```sh
   kubectl exec "$active" -c signal -- sh -ec 'kill -STOP "$(pidof df_engine)"'
   ```

   Save the old holder, generation and revision from `demo.sh state`.
   Wait for a greater generation and then issue a stale write directly,
   substituting the three captured values:

   ```sql
   SELECT * FROM otel_lease.commit_cursor(
       'leased-demo', '<old holder>', <old generation>, <old revision>, 'stale'
   );
   ```

   This must return zero rows. Use `bash demo.sh once "$active"` to ACK
   only the stopped pod's held request, then resume it with the same
   command as above and `-CONT` instead of `-STOP`. Without the pod argument,
   the successor could consume the one-shot ACK first. The old process must
   not commit; it returns to standby if it can confirm source cleanup,
   otherwise it exits for containment.
   Compare the new generation and revision with the successor's log and the
   durable row. Run `bash demo.sh lock-test` for the separate two-session
   SQL test proving that a takeover waits behind an in-flight ACK write.
5. **Progress store loss:** Hold the sink with pending source output.
   Disable `progress` connections and terminate existing progress sessions
   as the fixture administrator (run from the `postgres` database):

   ```sql
   ALTER DATABASE progress ALLOW_CONNECTIONS false;
   SELECT pg_terminate_backend(pid) FROM pg_stat_activity
   WHERE datname = 'progress';
   ```

   Switch the sink to `once`. Confirm the active receiver stops on uncertain
   authority and neither replica starts a new source epoch while progress is
   unavailable. Restore with `ALTER DATABASE progress ALLOW_CONNECTIONS true`
   and check that a fresh generation loads durable progress.
6. **Unleased baseline:** On a fresh demo, keep only one collector replica
   and remove the `progress_store` block and `lease_provider` binding from
   `collector.yaml`. Recreate the
   collector config map and restart the deployment. Expect local
   checkpoints and no rows in PostgreSQL's progress table. Do not run both
   modes against the same source simultaneously.

Reset the fixture with `bash demo.sh down` then `bash demo.sh up`. When done,
run `bash demo.sh down` and `kind delete cluster --name otel-leased-poc`.
Remove the temporary kubeconfig and its directory when no longer needed.

## Boundaries and next layer

Build with `postgresql-leased,kubernetes-lease`. Declare
`urn:otel:extension:kubernetes_lease` under `extensions`, bind `lease_provider`
on each participating node, and configure the PostgreSQL receiver's
`progress_store`. The typed provider API does not depend on Kubernetes or
PostgreSQL. Kubernetes names are derived from the pipeline group, pipeline,
node, and source IDs; the PostgreSQL table deliberately keeps the original
POC's `source_id` progress key to retain fenced progress across upgrades.
Keep that ID unique within the progress database. A changed query/cursor
fingerprint fails closed. This mode cannot import local cursor state or
deduplicate remote unbound readers. `checkpoint.directory` is unused.

Only namespace-scoped Lease `get`, `list`, `create`, and `update` are granted
in the demo. `balancing.enabled` is optional; it requires the three pod
identity fields shown in the manifest. Pod-owned heartbeat objects are
reused on container restart and garbage-collected with the pod. Membership
counts observed live replicas, not registrations. The local acquisition
target counts distinct eligible source keys, includes failover headroom,
and becomes inactive when membership is unavailable or stale. Stable
membership can request one bounded handoff at a time. It stops new work,
settles a pending ACK if possible, releases only after confirmed source
cleanup, and avoids immediately reclaiming that key. With only one source
no balancing move is appropriate. For a balancing exercise, run a set of
disjoint queries with distinct source IDs bound to the same extension, start
with one replica, then scale out and watch fenced rows move between replicas.

Loss or an ambiguous checkpoint result stops the current epoch. A receiver
that can confirm cleanup waits for election and a new generation and loads the
durable cursor, rather than assuming the write committed or didn't. A failed
Kubernetes request is not itself a new fence. The store serializes writes
that began before takeover, and the old generation cannot start another
successful commit after takeover. Source queries or sends already in flight
cannot be recalled; output delivered before checkpointing can replay.

Unlike the draft RFC's filesystem CAS, the PostgreSQL row lock serializes
takeover and progress installation in one store. The Kubernetes guard is a
candidate, never the SQL fence. An ambiguous Kubernetes acquire response
is reconciled against its unique pending nonce before the original local
cutoff. A failed renewal is fail-closed, not a
retry-until-expiry policy. The POC remains limited to one core per source
pipeline; local dispatch via `WorkCoordinator` is a follow-up.

For the next layer, `LeaseKey::subordinate` creates distinct planner/task
identities and `LeaseRegistration::membership` exposes an optional, fresh
advisory member count. Register non-source roles as ineligible for balancing
so they do not inflate the source count. `coordination.sql` owns the row-lock
protocol and `leased-single` mode boundary. The scraper's `SourceAuthority`
is the ACK commit seam.
