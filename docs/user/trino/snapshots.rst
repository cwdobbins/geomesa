Pinned archive snapshots
========================

Trusted applications may configure a dedicated ``TrinoDataStore`` with
``configureSnapshots(Map<String, TrinoSnapshot>)`` before its first discovery.
This is a programmatic server-side interface, not a query hint. Ordinary stores
continue to use current tables.

Each binding supplies an explicit physical table, positive numeric Iceberg
snapshot ID, table UUID, schema ID, frozen SimpleFeatureType, and validator.
The application must obtain these from a trusted immutable publication receipt
and check the current catalog UUID, retained snapshot/schema and retention policy
in the validator. Passing an unchecked snapshot ID does not establish identity.

Only configured products are exposed. Features, counts and bounds use the same
``FOR VERSION AS OF`` relation, while schema discovery copies the frozen type.
Preserve ``trino.visibility.column`` on that type whenever the snapshot has a
visibility column. Per-request delegated identity and authorization filtering
continue to apply. This binding does not authorize its caller.

Validators run before data SQL and during initial discovery. Failures propagate;
failed snapshot queries do not rediscover live schemas. The application should
validate bindings when exposing cached metadata, own connection/time budgets,
and dispose the dedicated store when retiring the publication. Do not reuse a
store for a different publication or fall back to current tables if a snapshot
has expired. Mutable branch/tag names are not used in data SQL.

The API accepts trusted frozen descriptors rather than inferring them from
current table properties. Applications must bind those descriptors to the
publication's schema identity, including default geometry and visibility.
