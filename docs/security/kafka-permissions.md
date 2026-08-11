# Kafka Service Principal Permissions

Kafka Menu authorization and Kafka broker authorization are independent.
Kafka Menu capabilities decide whether the server may attempt an operation.
The credentials selected for a cluster must separately identify a Kafka
principal whose broker ACLs permit the corresponding protocol requests.

Do not grant `Cluster:All` merely to make the UI work. Start from the rows used
by the enabled workflows, scope topic/group resources with literal or prefix
patterns, and verify the effective policy in the target Kafka distribution or
managed service. A custom authorizer or managed provider may impose additional
policy or prohibit an API entirely.

## Read Operations

| Kafka Menu capability/workflow                                      | Kafka protocol request                                          | Required Kafka ACL                                                                                         |
| ------------------------------------------------------------------- | --------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------- |
| `cluster.view`, `broker.view`: cluster and broker topology          | `DescribeCluster`, `ListGroups`                                 | `Describe` on `Cluster`; group listing may instead return only groups with `Describe` on each `Group`      |
| `topic.list`, `topic.view`: topic list and details                  | `Metadata`, `ListOffsets`                                       | `Describe` on each `Topic`                                                                                 |
| `topic.view_config`: topic configuration                            | `DescribeConfigs`                                               | `DescribeConfigs` on each `Topic`                                                                          |
| `message.read`: bounded message reads                               | `Fetch`, `ListOffsets`                                          | `Read` on each `Topic` (`Read` implies `Describe`)                                                         |
| `message.unmask`: reveal values hidden by Kafka Menu masking policy | no additional Kafka API; evaluated after bounded `message.read` | Same Kafka `Read` boundary as `message.read`; separate Kafka Menu role and audit are additionally required |
| `message.masking.manage`: configure topic/JSON-path masking policy  | no Kafka API                                                    | Kafka Menu application permission only; policy mutations are confirmed and audited                         |
| `consumer_group.view`: group list/detail/offsets                    | `ListGroups`, `DescribeGroups`, `OffsetFetch`, `ListOffsets`    | `Describe` on `Cluster` or each visible `Group`; `Describe` on the selected `Group` and referenced `Topic` |
| `acl.view`: ACL list                                                | `DescribeAcls`                                                  | `Describe` on `Cluster`                                                                                    |
| `quota.view`: client quota list                                     | `DescribeClientQuotas`                                          | `DescribeConfigs` on `Cluster`                                                                             |
| `scram.view`: SCRAM credential metadata                             | `DescribeUserScramCredentials`                                  | `Describe` on `Cluster`                                                                                    |
| `broker.view`: broker configuration                                 | `DescribeConfigs`                                               | `DescribeConfigs` on `Cluster`                                                                             |
| `broker.view`: broker log directories                               | `DescribeLogDirs`                                               | `Describe` on `Cluster`; Kafka may return an empty result when denied                                      |
| `topic.view`: active partition reassignments                        | `ListPartitionReassignments`                                    | `Describe` on `Cluster`                                                                                    |
| Connection negotiation                                              | `ApiVersions`                                                   | No Kafka ACL; this request participates in protocol negotiation                                            |

## Write Operations

| Kafka Menu capability/workflow                         | Kafka protocol request        | Required Kafka ACL                                                                                                            |
| ------------------------------------------------------ | ----------------------------- | ----------------------------------------------------------------------------------------------------------------------------- |
| `topic.create`                                         | `CreateTopics`                | `Create` on `Cluster`, or `Create` on each target `Topic` when the broker applies topic-level fallback                        |
| `topic.delete`                                         | `DeleteTopics`                | `Delete` on each target `Topic`                                                                                               |
| `topic.manage_partitions`                              | `CreatePartitions`            | `Alter` on each target `Topic`                                                                                                |
| `topic.alter_config`                                   | `IncrementalAlterConfigs`     | `AlterConfigs` on each target `Topic`                                                                                         |
| `message.produce`                                      | `Produce`, `InitProducerId`   | `Write` on each target `Topic`; additionally `IdempotentWrite` on `Cluster` while Kafka Menu idempotent production is enabled |
| `topic.delete_records`                                 | `DeleteRecords`               | `Delete` on each target `Topic`                                                                                               |
| `consumer_group.offset_reset`                          | `OffsetCommit`                | `Read` on the target `Group` and every target `Topic`                                                                         |
| `consumer_group.offset_reset` offset delete            | `OffsetDelete`                | `Delete` on the target `Group` and `Read` on every target `Topic`                                                             |
| `consumer_group.delete`                                | `DeleteGroups`                | `Delete` on each target `Group`                                                                                               |
| `consumer_group.remove_member`                         | `LeaveGroup`                  | `Read` on the target `Group`                                                                                                  |
| `acl.create` / `acl.delete`                            | `CreateAcls`, `DeleteAcls`    | `Alter` on `Cluster`                                                                                                          |
| `quota.update` / `quota.delete`                        | `AlterClientQuotas`           | `AlterConfigs` on `Cluster`                                                                                                   |
| `scram.update` / `scram.delete`                        | `AlterUserScramCredentials`   | `Alter` on `Cluster`; delegation-token authentication cannot perform this operation                                           |
| `topic.manage_partitions` reassignment                 | `AlterPartitionReassignments` | `Alter` on `Cluster`                                                                                                          |
| `broker.elect_leader` or `broker.elect_unclean_leader` | `ElectLeaders`                | `ClusterAction` on `Cluster`                                                                                                  |
| `broker.alter_config`                                  | `IncrementalAlterConfigs`     | `AlterConfigs` on `Cluster`                                                                                                   |
| `cluster.update_features`                              | `UpdateFeatures`              | `Alter` on `Cluster`                                                                                                          |

`AlterConfigs` implies `DescribeConfigs`; `Read`, `Write`, `Delete`, and `Alter`
each imply `Describe` for the same resource. These implications do not cross
resource types: `Read` on a topic does not grant `Read` on a group.

## Provisioning Pattern

Use a dedicated Kafka principal per stored cluster connection. Separate
read-only and write-enabled connections when operational policy requires a
stronger boundary than Kafka Menu's cluster `readonly` flag. Keep broker ACLs
at least as restrictive as the Kafka Menu group scopes.

Example for an idempotent producer restricted to topics with prefix
`orders-`:

```bash
kafka-acls.sh --bootstrap-server broker:9092 --command-config admin.properties \
  --add --allow-principal User:kafkamenu \
  --operation Write --topic orders- --resource-pattern-type prefixed

kafka-acls.sh --bootstrap-server broker:9092 --command-config admin.properties \
  --add --allow-principal User:kafkamenu \
  --operation IdempotentWrite --cluster
```

The file referenced by `--command-config` is external operator material. Do not
upload it through Kafka Menu or store it in audit/config exports.

## Authoritative References

- [Kafka documentation index for Kafka Menu](../reference/kafka-documentation.md)
- [Apache Kafka authorization primitives and protocol/resource table](https://kafka.apache.org/36/security/authorization-and-acls/#operations-and-resources-on-protocols)
- [Apache Kafka 4.0 Admin API behavior and authorization exceptions](https://kafka.apache.org/40/javadoc/org/apache/kafka/clients/admin/Admin.html)
- [Apache Kafka ACL operation implications](https://kafka.apache.org/40/javadoc/org/apache/kafka/common/acl/AclOperation.html)

The protocol table is the baseline for the built-in Kafka authorizer. Recheck
the documentation for the broker version and authorizer deployed in each
environment before provisioning production credentials.
