# Helm Deployment

The chart at `kubernetes/kafkamenu` deploys only the production Kafka Menu
application. PostgreSQL, Kafka, Keycloak, Schema Registry, ksqlDB and Kafka
Connect must already be available outside this Helm release.

## Prerequisites

- Kubernetes 1.27 or newer;
- Helm 3;
- a production Kafka Menu image in a registry reachable by the cluster;
- Traefik and its `Middleware` CRD when `traefikMiddleware.enabled=true`;
- existing PostgreSQL, Kafka and Keycloak endpoints;
- an application Secret and a root bootstrap Secret.

The demonstration GitLab pipeline publishes the application image as
`$CI_REGISTRY_IMAGE/kafkamenu:prod`. Kubernetes must never use the development
image.

## Create Secrets

Keep secret values outside Helm values and source control. The default chart
expects these Secrets in the release namespace:

```sh
kubectl create namespace kafkamenu
kubectl -n kafkamenu create secret generic kafkamenu-secrets \
  --from-literal=DATABASE_URL='postgres://kafkamenu:password@postgres.example:5432/kafkamenu?sslmode=require' \
  --from-literal=OIDC_SESSION_SECRET='<random-session-secret>' \
  --from-literal=ROOT_SESSION_SECRET='<random-root-session-secret>'
kubectl -n kafkamenu create secret generic kafkamenu-root-bootstrap \
  --from-file=root.bcrypt='<path-to-generated-bcrypt-file>'
```

The chart can create these Secrets when explicitly enabled, but that stores
their values in Helm release state. Existing externally managed Secrets are the
recommended production configuration.

## Production Values

Create an environment-specific file outside the repository:

```yaml
image:
  repository: registry.example.com/group/kafka-menu/kafkamenu
  tag: prod

config:
  PUBLIC_BASE_URL: https://kafkamenu.example.com
  KEYCLOAK_ISSUER_URL: https://keycloak.example.com/realms/kafkamenu
  KEYCLOAK_PUBLIC_URL: https://keycloak.example.com/realms/kafkamenu
  KAFKA_BOOTSTRAP_SERVERS: kafka-1.example:9092,kafka-2.example:9092,kafka-3.example:9092
  SCHEMA_REGISTRY_URL: https://schema-registry.example.com
  KSQLDB_URL: https://ksqldb.example.com
  TRUSTED_PROXIES: 10.42.0.0/16

ingress:
  hosts:
    - host: kafkamenu.example.com
      paths:
        - path: /
          pathType: Prefix
  tls:
    - secretName: kafkamenu-tls
      hosts:
        - kafkamenu.example.com
```

`AUTH_MODE` is fixed to `required`, and the chart schema accepts only the
production image tag `prod`. An image digest can additionally pin an immutable
production artifact.

## Validate And Install

Run all commands from the repository root:

```sh
helm lint kubernetes/kafkamenu
helm template kafka-menu kubernetes/kafkamenu \
  --namespace kafkamenu \
  --values /secure/path/values.prod.yaml
helm upgrade --install kafka-menu kubernetes/kafkamenu \
  --namespace kafkamenu \
  --create-namespace \
  --values /secure/path/values.prod.yaml \
  --wait \
  --timeout 10m
```

The managed-storage PVC is retained on Helm uninstall by default. Set
`persistence.existingClaim` to use a pre-provisioned claim. Do not delete the
claim until certificate, Kerberos and local-root verifier data is backed up or
no longer needed.

## Upgrade And Roll Back

Use the same release name and values file for upgrades:

```sh
helm upgrade kafka-menu kubernetes/kafkamenu \
  --namespace kafkamenu \
  --values /secure/path/values.prod.yaml \
  --wait \
  --timeout 10m
helm history kafka-menu --namespace kafkamenu
helm rollback kafka-menu 1 --namespace kafkamenu --wait
```
