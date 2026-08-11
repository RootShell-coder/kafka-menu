# Kafka Cluster Feature Updates And Recovery

Finalized Kafka feature levels are cluster metadata, not Kafka Menu settings.
Changing them can alter the metadata format understood by brokers and clients.
An unsupported downgrade can prevent brokers from joining the controller quorum.

## Before Apply

1. Confirm every broker is healthy and supports the target level shown by Kafka Menu.
2. Complete the Kafka-version-specific backup procedure for KRaft metadata (or ZooKeeper metadata on an older cluster) and preserve broker configuration.
3. Stop unrelated broker upgrades, partition reassignments and controller maintenance.
4. Use Kafka Menu preview immediately before apply. Never treat an old epoch as approval for a later update.
5. Require a maintenance window and rollback owner for downgrade or deletion. `allow_downgrade` is an acknowledgement, not proof of safety.

## Outcome Unknown Or Partial

Kafka admin requests are not context-cancellable. After a timeout, do not submit the same mutation with a new idempotency key. Open Operations and wait for read-after-write reconciliation. Inspect the feature levels reported by the controller quorum before deciding whether another action is required.

For a partial result, treat each feature independently. Do not assume the whole batch rolled back. Resolve the broker/controller error and create a new preview from the current finalized epoch.

## Recovery

1. Stop further feature changes and application writes that depend on the new level.
2. Capture Kafka Menu operation/audit IDs, broker/controller logs, current finalized epoch and every broker version.
3. Restore a broker/controller software version that supports the finalized metadata level. Follow the matching Apache Kafka upgrade/downgrade procedure; do not edit Kafka Menu PostgreSQL rows to change Kafka metadata.
4. Use the Kafka distribution's supported feature-management tooling against the controller quorum only after validating the target against every broker.
5. If the quorum cannot start, restore the captured Kafka metadata using the documented disaster-recovery procedure for that deployment.
6. Refresh Kafka Menu Features and verify all brokers report one compatible supported range and the expected finalized epoch before resuming writes.

Kafka Menu deliberately provides no force flag, arbitrary protocol request editor or automatic retry for `UpdateFeatures`.

The durable operation manager does not repeat the service's stale-preview
check. The service performs the single authoritative epoch read immediately
before `UpdateFeatures`; duplicating this check creates an avoidable epoch race
on active KRaft clusters. A genuinely changed epoch is returned as a typed
`conflict` and requires a fresh preview and confirmation.
