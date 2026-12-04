# MySQL shared-query and native transport prerequisites

This local non-PR checkpoint combines the shared `SourceQuery` MySQL wrapper
and exact value conversion with the pinned, bounded native transport.
It has no result executor, adapter or registered receiver factory.

MySQL follows the Oracle, PostgreSQL and SQL Server query contract.
Incremental statements require an explicit projection, a strict cursor guard
and exact ascending cursor ordering. Native cursor roles retain lexical
occurrence order, including repeated binds and projection expressions.
The shared compiler validates structure, not arbitrary paging completeness.
Operators own stable filtering, unique keys, immutability and commit visibility.

Incremental SQL adds a bound `LIMIT ?` successor probe. Snapshot SQL retains
authored limits and offsets without a generated limit or page-limit bind.
Runtime consumers must observe EOF within snapshot row, byte and operation
budgets, retiring promptly on overflow rather than draining an unbounded result.
The new `mysql_query_v2` fingerprint intentionally changes checkpoint identity.

Transport retains accepted `mysql_async` Git revision
`0c88ee27cd1e1eef77e2db4c66edc254a64f545b` with `mysql_common 0.38.2`,
provider-neutral defaults and verified TLS. Offline/idle and establishment
deadline errors report availability; query deadlines remain deadline errors.
Retry requires confirmed joined disposal. Stale sequence errors are recoverable
only in the idempotent pre-query session probe, never query decoding.

The worker owns its native runtime, capacity-one queue and bounded blocking
pool. Preserve packet/metadata bounds, immutable process buffer-pool settings,
credential redaction, cancellation scope and confirmed disposal before
replacement. The [TLS fixture](fixtures/tls/README.md) provides preflight,
not receiver qualification.
