# Leased PostgreSQL receiver POC

This disposable demo runs two single-core collectors against one synthetic
append-only source. The Kubernetes Lease selects a candidate; the `progress`
database alone grants generations and serializes takeovers and ACK commits.
The source connection remains read-only. The coordination role can execute
the four functions but cannot update tables directly.

## Run on a disposable cluster

From `rust/otap-dataflow`, using Docker, kind, kubectl, and OpenSSL:

```sh
kind create cluster --name otel-leased-poc
docker build --build-context otel-arrow=../../ \
  --build-arg FEATURES=postgresql-leased --build-arg RUSTFLAGS="" \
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
   equal the durable revision observed after the delete; on `once`, its
   revisions must advance from there, rather than reset to zero.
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

   This must return zero rows. Set the sink to `once` and immediately resume
   the stopped process with the same command as above and `-CONT` instead
   of `-STOP`. The old process must not commit; it may exit and restart.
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
   and remove the `leased` stanza from `collector.yaml`. Recreate the
   collector config map and restart the deployment. Expect local
   checkpoints and no rows in PostgreSQL's progress table. Do not run both
   modes against the same source simultaneously.

Reset the fixture with `bash demo.sh down` then `bash demo.sh up`. When done,
run `bash demo.sh down` and `kind delete cluster --name otel-leased-poc`.

## Boundaries and next layer

Build with `postgresql-leased` and set the receiver's `leased` block to enable
this experimental composite-cursor mode. `source_id` is the stable progress
key; changed query/cursor fingerprints fail closed. Pre-create one Lease for
that source and grant `get` and `update` on only that name in its namespace.
`checkpoint.directory` is still required by the shared config but is unused.
This mode cannot import a local cursor or deduplicate remote unleased readers.

Loss or an ambiguous checkpoint result stops the current receiver. A
restarted receiver waits for election and a new generation and loads the
durable cursor, rather than assuming the write committed or didn't. A failed
Kubernetes request is not itself a new fence. The store serializes writes
that began before takeover, and the old generation cannot start another
successful commit after takeover. Source queries or sends already in flight
cannot be recalled; output delivered before checkpointing can replay.

For the next layer, `leased.rs` is the election and ownership adapter,
`coordination.sql` owns the row-lock protocol and `leased-single` mode
boundary, and the scraper's `SourceAuthority` is the ACK commit seam.
