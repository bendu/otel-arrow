# Kubernetes Lease provider

Enable `kubernetes-lease` and declare `urn:otel:extension:kubernetes_lease`
as a pipeline extension. Bind a participating receiver's `lease_provider`
capability to that extension. See the
[PostgreSQL failover demo](../../../contrib-nodes/src/receivers/postgresql_receiver/fixtures/leased/README.md)
for configuration, permissions, and fault checks.

The extension uses in-cluster credentials and namespace-scoped Lease API
access. Source names are derived from canonical pipeline and receiver
identifiers. `lease_duration` has whole-second precision, and
`renew_interval + 3 * api_timeout` must be less than `lease_duration`.
Renewal, release, and ambiguous-acquire reconciliation are tied to one
candidate generation. Consumers must check the returned local deadline
and, for durable writes, enforce their own authoritative store fence.

Optional `balancing.enabled` uses one extension per namespace and pool in
each pod. Set `POD_UID`, `POD_NAME`, and `POD_NAMESPACE` via the Downward API
so the extension can create or reuse its pod-owned heartbeat Lease.
Acquisition/renewal calls schedule at most one bounded heartbeat/list
request per pool, independently of candidate confirmation. When calls
stop, no further heartbeat tasks are scheduled. Membership is advisory and
absent until a bounded snapshot stabilizes. If listing is stale or exceeds
64 objects,
ordinary candidate election remains available without balancing.
