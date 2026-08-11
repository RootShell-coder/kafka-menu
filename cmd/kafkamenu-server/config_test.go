package main

import (
	"strings"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

func TestLoadServerConfigDefaultsAreValid(t *testing.T) {
	clearServerConfigEnv(t)
	t.Setenv("AUTH_MODE", "development")

	cfg, err := loadServerConfig()
	if err != nil {
		t.Fatalf("load server config: %v", err)
	}
	if cfg.HTTPAddr != ":8080" {
		t.Fatalf("HTTPAddr = %q, want default", cfg.HTTPAddr)
	}
	if cfg.RequestLimit != 10*time.Second {
		t.Fatalf("RequestLimit = %v, want 10s", cfg.RequestLimit)
	}
	if cfg.KafkaScheduler != kafka.DefaultSchedulerOptions() {
		t.Fatalf("KafkaScheduler = %#v, want defaults", cfg.KafkaScheduler)
	}
	if cfg.ReadinessTimeout != 2*time.Second || cfg.RequireKafkaReadiness || cfg.RequireSchemaReadiness || cfg.RequireKSQLReadiness {
		t.Fatalf("unexpected readiness defaults: %#v", cfg)
	}
	if cfg.StaticAssets.Mode != staticAssetsModeEmbedded {
		t.Fatalf("StaticAssets.Mode = %q, want embedded", cfg.StaticAssets.Mode)
	}
	if !cfg.InitialClusterSeed {
		t.Fatal("initial cluster seed must remain enabled by default")
	}
	if len(cfg.KafkaCluster.BootstrapServers) != 3 {
		t.Fatalf("bootstrap servers = %#v, want default 3-node Kafka", cfg.KafkaCluster.BootstrapServers)
	}
	if cfg.KafkaCluster.KafkaVersion != "4.0.0" {
		t.Fatalf("Kafka version = %q, want local seed version 4.0.0", cfg.KafkaCluster.KafkaVersion)
	}
	if cfg.RootSessions == nil || cfg.RootSessions.Available() {
		t.Fatalf("root sessions should exist but stay unavailable until root password is configured")
	}
}

func TestLoadServerConfigCanDisableInitialClusterSeed(t *testing.T) {
	clearServerConfigEnv(t)
	t.Setenv("AUTH_MODE", "required")
	t.Setenv("ROOT_PASSWORD", "secret")
	t.Setenv("DATABASE_URL", "postgres://user:password@postgres/kafkamenu")
	t.Setenv("INITIAL_CLUSTER_SEED_ENABLED", "false")
	t.Setenv("KAFKA_BOOTSTRAP_SERVERS", ",")

	cfg, err := loadServerConfig()
	if err != nil {
		t.Fatalf("load server config without initial cluster: %v", err)
	}
	if cfg.InitialClusterSeed {
		t.Fatal("initial cluster seed must be disabled")
	}
}

func TestLoadServerConfigRequiresExplicitAuthMode(t *testing.T) {
	clearServerConfigEnv(t)
	_, err := loadServerConfig()
	if err == nil || !strings.Contains(err.Error(), "AUTH_MODE") {
		t.Fatalf("error = %v, want explicit AUTH_MODE requirement", err)
	}
}

func TestLoadServerConfigRequiredAuthRejectsMissingProvider(t *testing.T) {
	clearServerConfigEnv(t)
	t.Setenv("AUTH_MODE", "required")
	_, err := loadServerConfig()
	if err == nil || !strings.Contains(err.Error(), "needs OIDC_ENABLED=true or configured root credentials") {
		t.Fatalf("error = %v, want required auth provider error", err)
	}
}

func TestLoadServerConfigRequiredRootRejectsMissingAuditStorage(t *testing.T) {
	clearServerConfigEnv(t)
	t.Setenv("AUTH_MODE", "required")
	t.Setenv("ROOT_PASSWORD", "secret")
	_, err := loadServerConfig()
	if err == nil || !strings.Contains(err.Error(), "DATABASE_URL is required") {
		t.Fatalf("error = %v, want required audit storage error", err)
	}
}

func TestLoadServerConfigEnablesRootSessionsFromExplicitPassword(t *testing.T) {
	clearServerConfigEnv(t)
	t.Setenv("AUTH_MODE", "required")
	t.Setenv("ROOT_PASSWORD", "secret")
	t.Setenv("DATABASE_URL", "postgres://user:password@postgres/kafkamenu")

	cfg, err := loadServerConfig()
	if err != nil {
		t.Fatalf("load server config: %v", err)
	}
	if cfg.RootSessions == nil || !cfg.RootSessions.Available() {
		t.Fatal("root sessions should be available when ROOT_PASSWORD is configured")
	}
}

func TestLoadServerConfigRejectsAmbiguousRootPasswordSources(t *testing.T) {
	clearServerConfigEnv(t)
	t.Setenv("AUTH_MODE", "required")
	t.Setenv("ROOT_PASSWORD", "secret")
	t.Setenv("ROOT_PASSWORD_HASH", "hash")

	_, err := loadServerConfig()
	if err == nil || !strings.Contains(err.Error(), "configure only one") {
		t.Fatalf("error = %v, want root password source conflict", err)
	}
}

func TestLoadServerConfigRejectsInvalidTrustedProxy(t *testing.T) {
	clearServerConfigEnv(t)
	t.Setenv("AUTH_MODE", "development")
	t.Setenv("TRUSTED_PROXIES", "not-an-ip")

	_, err := loadServerConfig()
	if err == nil || !strings.Contains(err.Error(), "trusted proxy") {
		t.Fatalf("error = %v, want trusted proxy error", err)
	}
}

func TestLoadServerConfigRejectsInvalidStaticAssetsMode(t *testing.T) {
	clearServerConfigEnv(t)
	t.Setenv("AUTH_MODE", "development")
	t.Setenv("STATIC_ASSETS_MODE", "invalid")

	_, err := loadServerConfig()
	if err == nil || !strings.Contains(err.Error(), "STATIC_ASSETS_MODE") {
		t.Fatalf("error = %v, want static assets mode error", err)
	}
}

func TestLoadServerConfigRejectsRelativeCertificateVolumeDirectory(t *testing.T) {
	clearServerConfigEnv(t)
	t.Setenv("AUTH_MODE", "development")
	t.Setenv("CERTIFICATE_VOLUME_DIR", "certificates")

	_, err := loadServerConfig()
	if err == nil || !strings.Contains(err.Error(), "CERTIFICATE_VOLUME_DIR must be absolute") {
		t.Fatalf("error = %v, want absolute certificate volume directory error", err)
	}
}

func TestLoadServerConfigRejectsRelativeKerberosVolumeDirectory(t *testing.T) {
	clearServerConfigEnv(t)
	t.Setenv("AUTH_MODE", "development")
	t.Setenv("KERBEROS_VOLUME_DIR", "kerberos")
	_, err := loadServerConfig()
	if err == nil || !strings.Contains(err.Error(), "KERBEROS_VOLUME_DIR must be absolute") {
		t.Fatalf("error = %v", err)
	}
}

func TestLoadServerConfigRejectsInvalidBoolean(t *testing.T) {
	clearServerConfigEnv(t)
	t.Setenv("AUTH_MODE", "development")
	t.Setenv("KAFKA_CLUSTER_READONLY", "maybe")

	_, err := loadServerConfig()
	if err == nil || !strings.Contains(err.Error(), "KAFKA_CLUSTER_READONLY") {
		t.Fatalf("error = %v, want boolean config error", err)
	}
}

func TestLoadServerConfigReadsReadinessRequirements(t *testing.T) {
	clearServerConfigEnv(t)
	t.Setenv("AUTH_MODE", "development")
	t.Setenv("READINESS_TIMEOUT", "3s")
	t.Setenv("READINESS_REQUIRE_KAFKA", "true")
	t.Setenv("READINESS_REQUIRE_SCHEMA_REGISTRY", "true")
	t.Setenv("READINESS_REQUIRE_KSQLDB", "true")

	cfg, err := loadServerConfig()
	if err != nil {
		t.Fatalf("load server config: %v", err)
	}
	if cfg.ReadinessTimeout != 3*time.Second || !cfg.RequireKafkaReadiness || !cfg.RequireSchemaReadiness || !cfg.RequireKSQLReadiness {
		t.Fatalf("unexpected readiness config: %#v", cfg)
	}
}

func TestLoadServerConfigReadsKafkaScheduler(t *testing.T) {
	clearServerConfigEnv(t)
	t.Setenv("AUTH_MODE", "development")
	t.Setenv("KAFKA_ADMIN_MAX_CONCURRENCY", "12")
	t.Setenv("KAFKA_ADMIN_QUEUE_DEPTH", "500")
	t.Setenv("KAFKA_ADMIN_MAX_QUEUE_AGE", "45s")
	t.Setenv("KAFKA_ADMIN_START_INTERVAL", "5ms")
	cfg, err := loadServerConfig()
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if cfg.KafkaScheduler.MaxConcurrent != 12 || cfg.KafkaScheduler.MaxQueueDepth != 500 || cfg.KafkaScheduler.MaxQueueAge != 45*time.Second || cfg.KafkaScheduler.StartInterval != 5*time.Millisecond {
		t.Fatalf("scheduler config = %#v", cfg.KafkaScheduler)
	}
}

func TestLoadServerConfigRejectsInvalidKafkaScheduler(t *testing.T) {
	clearServerConfigEnv(t)
	t.Setenv("AUTH_MODE", "development")
	t.Setenv("KAFKA_ADMIN_MAX_CONCURRENCY", "0")
	if _, err := loadServerConfig(); err == nil || !strings.Contains(err.Error(), "KAFKA_ADMIN_MAX_CONCURRENCY") {
		t.Fatalf("error = %v", err)
	}
}

func TestLoadServerConfigReadsProducePolicy(t *testing.T) {
	clearServerConfigEnv(t)
	t.Setenv("AUTH_MODE", "development")
	t.Setenv("KAFKA_PRODUCE_REQUIRED_ACKS", "all")
	t.Setenv("KAFKA_PRODUCE_IDEMPOTENCE", "enabled")
	t.Setenv("KAFKA_PRODUCE_RETRY_MAX", "7")
	t.Setenv("KAFKA_PRODUCE_RETRY_BACKOFF_MS", "250")
	t.Setenv("KAFKA_PRODUCE_COMPRESSION", "zstd")
	t.Setenv("KAFKA_PRODUCE_PARTITIONER", "random")
	t.Setenv("KAFKA_PRODUCE_MAX_RECORD_BYTES", "2000000")
	t.Setenv("KAFKA_PRODUCE_MAX_REQUEST_BYTES", "4000000")
	cfg, err := loadServerConfig()
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	policy, err := cfg.KafkaCluster.EffectiveProducePolicy()
	if err != nil {
		t.Fatalf("effective policy: %v", err)
	}
	if policy.RetryMax != 7 || policy.RetryBackoff != 250*time.Millisecond || policy.Compression != "zstd" || policy.Partitioner != "random" || policy.MaxRecordBytes != 2_000_000 || policy.MaxRequestBytes != 4_000_000 {
		t.Fatalf("produce policy = %#v", policy)
	}
}

func TestLoadServerConfigRejectsInvalidPlatformURL(t *testing.T) {
	clearServerConfigEnv(t)
	t.Setenv("AUTH_MODE", "development")
	t.Setenv("SCHEMA_REGISTRY_URL", "ftp://schema-registry")

	_, err := loadServerConfig()
	if err == nil || !strings.Contains(err.Error(), "SCHEMA_REGISTRY_URL") {
		t.Fatalf("error = %v, want schema registry URL error", err)
	}
}

func TestLoadServerConfigRejectsPlatformURLCredentials(t *testing.T) {
	clearServerConfigEnv(t)
	t.Setenv("AUTH_MODE", "development")
	t.Setenv("KSQLDB_URL", "https://user:password@ksql.example")

	_, err := loadServerConfig()
	if err == nil || !strings.Contains(err.Error(), "must not contain credentials") {
		t.Fatalf("error = %v, want credential URL error", err)
	}
}

func TestLoadServerConfigRejectsEmptyKafkaBootstrap(t *testing.T) {
	clearServerConfigEnv(t)
	t.Setenv("AUTH_MODE", "development")
	t.Setenv("KAFKA_BOOTSTRAP_SERVERS", ",")

	_, err := loadServerConfig()
	if err == nil || !strings.Contains(err.Error(), "bootstrap servers") {
		t.Fatalf("error = %v, want bootstrap config error", err)
	}
}

func TestLoadServerConfigEnablesOIDCWithRequiredSettings(t *testing.T) {
	clearServerConfigEnv(t)
	t.Setenv("AUTH_MODE", "required")
	t.Setenv("OIDC_ENABLED", "true")
	t.Setenv("DATABASE_URL", "postgres://user:password@postgres/kafkamenu")
	t.Setenv("KEYCLOAK_ISSUER_URL", "http://keycloak:8080/realms/kafkamenu")
	t.Setenv("KEYCLOAK_PUBLIC_URL", "http://localhost:18081/realms/kafkamenu")
	t.Setenv("KEYCLOAK_CLIENT_ID", "kafkamenu-web")
	t.Setenv("OIDC_SESSION_SECRET", "test-oidc-session-secret-32-bytes")
	t.Setenv("AUDIT_INCLUDE_OIDC_EMAIL", "true")

	cfg, err := loadServerConfig()
	if err != nil {
		t.Fatalf("load OIDC config: %v", err)
	}
	if !cfg.OIDCEnabled || cfg.KeycloakClientID != "kafkamenu-web" || cfg.OIDCSessionTTL != 8*time.Hour || !cfg.AuditIncludeOIDCEmail {
		t.Fatalf("unexpected OIDC config: %#v", cfg)
	}
}

func TestLoadServerConfigRejectsShortOIDCSessionSecret(t *testing.T) {
	clearServerConfigEnv(t)
	t.Setenv("AUTH_MODE", "required")
	t.Setenv("OIDC_ENABLED", "true")
	t.Setenv("DATABASE_URL", "postgres://user:password@postgres/kafkamenu")
	t.Setenv("KEYCLOAK_ISSUER_URL", "http://keycloak:8080/realms/kafkamenu")
	t.Setenv("KEYCLOAK_PUBLIC_URL", "http://localhost:18081/realms/kafkamenu")
	t.Setenv("KEYCLOAK_CLIENT_ID", "kafkamenu-web")
	t.Setenv("OIDC_SESSION_SECRET", "too-short")

	_, err := loadServerConfig()
	if err == nil || !strings.Contains(err.Error(), "at least 32 bytes") {
		t.Fatalf("error = %v, want OIDC session secret length error", err)
	}
}

func TestLoadServerConfigRejectsOIDCWithoutStorage(t *testing.T) {
	clearServerConfigEnv(t)
	t.Setenv("AUTH_MODE", "required")
	t.Setenv("OIDC_ENABLED", "true")
	t.Setenv("KEYCLOAK_ISSUER_URL", "http://keycloak:8080/realms/kafkamenu")
	t.Setenv("KEYCLOAK_PUBLIC_URL", "http://localhost:18081/realms/kafkamenu")
	t.Setenv("KEYCLOAK_CLIENT_ID", "kafkamenu-web")
	t.Setenv("OIDC_SESSION_SECRET", "test-session-secret")

	_, err := loadServerConfig()
	if err == nil || !strings.Contains(err.Error(), "DATABASE_URL") {
		t.Fatalf("error = %v, want OIDC storage requirement", err)
	}
}

func clearServerConfigEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		"AUTH_MODE",
		"HTTP_ADDR",
		"LOG_LEVEL",
		"PUBLIC_BASE_URL",
		"DATABASE_URL",
		"CERTIFICATE_VOLUME_DIR",
		"KERBEROS_VOLUME_DIR",
		"KEYCLOAK_ISSUER_URL",
		"KEYCLOAK_PUBLIC_URL",
		"KEYCLOAK_CLIENT_ID",
		"OIDC_ENABLED",
		"OIDC_SESSION_SECRET",
		"OIDC_SESSION_TTL",
		"AUDIT_INCLUDE_OIDC_EMAIL",
		"SCHEMA_REGISTRY_URL",
		"KSQLDB_URL",
		"REQUEST_TIMEOUT",
		"READINESS_TIMEOUT",
		"READINESS_REQUIRE_KAFKA",
		"READINESS_REQUIRE_SCHEMA_REGISTRY",
		"READINESS_REQUIRE_KSQLDB",
		"TRUSTED_PROXIES",
		"STATIC_ASSETS_MODE",
		"STATIC_ASSETS_DIR",
		"ROOT_PASSWORD",
		"ROOT_PASSWORD_FILE",
		"ROOT_PASSWORD_HASH",
		"ROOT_PASSWORD_BCRYPT_HASH",
		"ROOT_PASSWORD_BCRYPT_FILE",
		"ROOT_SESSION_SECRET",
		"ROOT_SESSION_TTL",
		"INITIAL_CLUSTER_SEED_ENABLED",
		"KAFKA_CLUSTER_ID",
		"KAFKA_CLUSTER_NAME",
		"KAFKA_BOOTSTRAP_SERVERS",
		"KAFKA_TLS_ENABLED",
		"KAFKA_TLS_SERVER_NAME",
		"KAFKA_TLS_MIN_VERSION",
		"KAFKA_CLIENT_ID",
		"KAFKA_RACK_ID",
		"KAFKA_METADATA_REFRESH_MS",
		"KAFKA_METADATA_RETRY_MAX",
		"KAFKA_METADATA_BACKOFF_MS",
		"KAFKA_DIAL_TIMEOUT_MS",
		"KAFKA_READ_TIMEOUT_MS",
		"KAFKA_WRITE_TIMEOUT_MS",
		"KAFKA_PRODUCE_REQUIRED_ACKS",
		"KAFKA_PRODUCE_IDEMPOTENCE",
		"KAFKA_PRODUCE_RETRY_MAX",
		"KAFKA_PRODUCE_RETRY_BACKOFF_MS",
		"KAFKA_PRODUCE_COMPRESSION",
		"KAFKA_PRODUCE_PARTITIONER",
		"KAFKA_PRODUCE_MAX_RECORD_BYTES",
		"KAFKA_PRODUCE_MAX_REQUEST_BYTES",
		"KAFKA_SASL_MECHANISM",
		"KAFKA_SECRET_REF",
		"KAFKA_VERSION",
		"KAFKA_CLUSTER_READONLY",
		"KAFKA_ADMIN_MAX_CONCURRENCY",
		"KAFKA_ADMIN_QUEUE_DEPTH",
		"KAFKA_ADMIN_MAX_QUEUE_AGE",
		"KAFKA_ADMIN_START_INTERVAL",
	} {
		t.Setenv(key, "")
	}
}
