# Apache Kafka Documentation References

Use this page as the external reference index for Kafka behavior documented by
Kafka Menu. Apache Kafka documentation is authoritative for broker protocols,
configuration, security and operational semantics. Kafka Menu documentation
remains authoritative for this application''s UI, limits, authorization, audit
and persistence behavior.

## Version selection

Kafka Menu requires an explicit `kafka_version` for every cluster. Consult the
Apache Kafka documentation for that exact broker major/minor version before
changing production configuration or credentials.

The links below are pinned to Apache Kafka 4.0 because it is the current Kafka
Menu destructive-test and compatibility baseline. Use the
[Apache Kafka documentation selector](https://kafka.apache.org/documentation/)
to switch to the version deployed in the target cluster. Do not assume that a
configuration, API or authorization requirement is identical across versions
or vendor distributions.

## Primary entry points

- [Kafka 4.0 APIs](https://kafka.apache.org/40/apis/)
- [Kafka protocol guide](https://kafka.apache.org/protocol/)
- [Kafka 4.0 configuration index](https://kafka.apache.org/40/configuration/)
- [Kafka 4.0 Admin API Javadoc](https://kafka.apache.org/40/javadoc/org/apache/kafka/clients/admin/Admin.html)

## Configuration

- [Broker configuration](https://kafka.apache.org/40/configuration/broker-configs/)
- [Topic-level configuration](https://kafka.apache.org/40/configuration/topic-level-configs/)
- [Producer configuration](https://kafka.apache.org/40/configuration/producer-configs/)
- [Consumer configuration](https://kafka.apache.org/40/configuration/consumer-configs/)
- [Admin client configuration](https://kafka.apache.org/40/configuration/admin-configs/)
- [Kafka Connect configuration](https://kafka.apache.org/40/configuration/kafka-connect-configs/)

Kafka Menu shows effective broker/topic configuration and supports selected
bounded mutations. It does not replace the version-specific definitions,
defaults, valid values or update modes in the Apache configuration reference.

## Operations

- [Basic Kafka operations](https://kafka.apache.org/40/operations/basic-kafka-operations/)
- [Kafka monitoring](https://kafka.apache.org/40/operations/monitoring/)
- [KRaft operations](https://kafka.apache.org/40/operations/kraft/)
- [Consumer rebalance protocol](https://kafka.apache.org/40/operations/consumer-rebalance-protocol/)

Use these references when validating topic lifecycle, partition reassignment,
consumer-group behavior, broker diagnostics and KRaft controller operation.
Kafka Menu''s persisted read models and durable mutation lifecycle are additional
application-level contracts.

## Security

- [Security overview](https://kafka.apache.org/40/security/security-overview/)
- [Listener configuration](https://kafka.apache.org/40/security/listener-configuration/)
- [SSL encryption and authentication](https://kafka.apache.org/40/security/encryption-and-authentication-using-ssl/)
- [SASL authentication](https://kafka.apache.org/40/security/authentication-using-sasl/)
- [Authorization and ACLs](https://kafka.apache.org/40/security/authorization-and-acls/)
- [ACL operation implications](https://kafka.apache.org/40/javadoc/org/apache/kafka/common/acl/AclOperation.html)

Kafka Menu capabilities decide whether the application attempts an operation.
Kafka credentials, Kafka ACLs and the broker authorizer remain the Kafka
enforcement boundary.

## Kafka Connect

- [Kafka Connect overview](https://kafka.apache.org/40/kafka-connect/overview/)
- [Kafka Connect user guide](https://kafka.apache.org/40/kafka-connect/user-guide/)
- [Kafka Connect administration](https://kafka.apache.org/40/kafka-connect/administration/)

Kafka Menu adds per-cluster endpoint isolation, write-only credentials, bounded
responses, capability checks, readonly checks, durable operations and sanitized
audit around the upstream Kafka Connect REST behavior.

## Kafka Menu cross-references

- [Kafka platform and Sarama coverage](sarama-coverage.md)
- [Kafka service-principal permissions](../security/kafka-permissions.md)
- [Docker Swarm environment](../operations/swarm-deployment.md)
- [Kafka Menu operations guide](../operations/operations.md)
- [Kafka Menu API design](../architecture/api-design.md)

When Apache documentation and observed broker behavior differ, verify the exact
broker version, vendor distribution, enabled features and authorizer. Record any
Kafka Menu compatibility decision in the platform coverage document and its
tests.
