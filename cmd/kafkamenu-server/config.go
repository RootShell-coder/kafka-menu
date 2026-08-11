package main

import (
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/identity"
	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

type serverConfig struct {
	AuthMode                   string
	HTTPAddr                   string
	LogLevel                   string
	Version                    string
	Logger                     *slog.Logger
	PublicBase                 string
	DatabaseURL                string
	CertificateVolumeDir       string
	KerberosVolumeDir          string
	KeycloakURL                string
	KeycloakPublicURL          string
	KeycloakClientID           string
	OIDCEnabled                bool
	OIDCSessionSecret          string
	OIDCSessionTTL             time.Duration
	AuditIncludeOIDCEmail      bool
	SchemaURL                  string
	KSQLDBURL                  string
	KafkaConnectURL            string
	KafkaConnectInstallerToken string
	RequestLimit               time.Duration
	ReadinessTimeout           time.Duration
	RequireKafkaReadiness      bool
	RequireSchemaReadiness     bool
	RequireKSQLReadiness       bool
	TrustedProxy               trustedProxyConfig
	StaticAssets               staticAssetsConfig
	RootSessions               *identity.RootSessionManager
	InitialClusterSeed         bool
	KafkaCluster               kafka.ClusterConfig
	KafkaScheduler             kafka.SchedulerOptions
}

func loadServerConfig() (serverConfig, error) {
	requestLimit, err := durationEnv("REQUEST_TIMEOUT", 10*time.Second)
	if err != nil {
		return serverConfig{}, err
	}
	readinessTimeout, err := durationEnv("READINESS_TIMEOUT", 2*time.Second)
	if err != nil {
		return serverConfig{}, err
	}
	requireKafkaReadiness, err := boolEnv("READINESS_REQUIRE_KAFKA", false)
	if err != nil {
		return serverConfig{}, err
	}
	requireSchemaReadiness, err := boolEnv("READINESS_REQUIRE_SCHEMA_REGISTRY", false)
	if err != nil {
		return serverConfig{}, err
	}
	requireKSQLReadiness, err := boolEnv("READINESS_REQUIRE_KSQLDB", false)
	if err != nil {
		return serverConfig{}, err
	}
	trustedProxy, err := parseTrustedProxies(envDefault("TRUSTED_PROXIES", ""))
	if err != nil {
		return serverConfig{}, err
	}
	staticAssets, err := parseStaticAssetsConfig(
		envDefault("STATIC_ASSETS_MODE", staticAssetsModeEmbedded),
		envDefault("STATIC_ASSETS_DIR", ""),
	)
	if err != nil {
		return serverConfig{}, err
	}
	rootSessions, err := loadRootSessions()
	if err != nil {
		return serverConfig{}, err
	}
	tlsEnabled, err := boolEnv("KAFKA_TLS_ENABLED", false)
	if err != nil {
		return serverConfig{}, err
	}
	tlsMinVersion, err := kafka.NormalizeTLSMinimumVersion(envDefault("KAFKA_TLS_MIN_VERSION", ""))
	if err != nil {
		return serverConfig{}, err
	}
	tlsServerName, err := kafka.NormalizeTLSServerName(envDefault("KAFKA_TLS_SERVER_NAME", ""))
	if err != nil {
		return serverConfig{}, err
	}
	metadataRefreshMS, err := nonNegativeIntEnv("KAFKA_METADATA_REFRESH_MS", 0)
	if err != nil {
		return serverConfig{}, err
	}
	metadataRetryMax, err := nonNegativeIntEnv("KAFKA_METADATA_RETRY_MAX", 0)
	if err != nil {
		return serverConfig{}, err
	}
	metadataBackoffMS, err := nonNegativeIntEnv("KAFKA_METADATA_BACKOFF_MS", 0)
	if err != nil {
		return serverConfig{}, err
	}
	dialTimeoutMS, err := nonNegativeIntEnv("KAFKA_DIAL_TIMEOUT_MS", 0)
	if err != nil {
		return serverConfig{}, err
	}
	readTimeoutMS, err := nonNegativeIntEnv("KAFKA_READ_TIMEOUT_MS", 0)
	if err != nil {
		return serverConfig{}, err
	}
	writeTimeoutMS, err := nonNegativeIntEnv("KAFKA_WRITE_TIMEOUT_MS", 0)
	if err != nil {
		return serverConfig{}, err
	}
	produceRetryMax, err := nonNegativeIntEnv("KAFKA_PRODUCE_RETRY_MAX", 0)
	if err != nil {
		return serverConfig{}, err
	}
	produceRetryBackoffMS, err := nonNegativeIntEnv("KAFKA_PRODUCE_RETRY_BACKOFF_MS", 0)
	if err != nil {
		return serverConfig{}, err
	}
	produceMaxRecordBytes, err := nonNegativeIntEnv("KAFKA_PRODUCE_MAX_RECORD_BYTES", 0)
	if err != nil {
		return serverConfig{}, err
	}
	produceMaxRequestBytes, err := nonNegativeIntEnv("KAFKA_PRODUCE_MAX_REQUEST_BYTES", 0)
	if err != nil {
		return serverConfig{}, err
	}
	readOnly, err := boolEnv("KAFKA_CLUSTER_READONLY", true)
	if err != nil {
		return serverConfig{}, err
	}
	oidcEnabled, err := boolEnv("OIDC_ENABLED", false)
	if err != nil {
		return serverConfig{}, err
	}
	oidcSessionTTL, err := durationEnv("OIDC_SESSION_TTL", 8*time.Hour)
	if err != nil {
		return serverConfig{}, err
	}
	auditIncludeOIDCEmail, err := boolEnv("AUDIT_INCLUDE_OIDC_EMAIL", false)
	if err != nil {
		return serverConfig{}, err
	}
	initialClusterSeed, err := boolEnv("INITIAL_CLUSTER_SEED_ENABLED", true)
	if err != nil {
		return serverConfig{}, err
	}
	schedulerDefaults := kafka.DefaultSchedulerOptions()
	schedulerConcurrency, err := positiveIntEnv("KAFKA_ADMIN_MAX_CONCURRENCY", schedulerDefaults.MaxConcurrent)
	if err != nil {
		return serverConfig{}, err
	}
	schedulerQueueDepth, err := positiveIntEnv("KAFKA_ADMIN_QUEUE_DEPTH", schedulerDefaults.MaxQueueDepth)
	if err != nil {
		return serverConfig{}, err
	}
	schedulerQueueAge, err := durationEnv("KAFKA_ADMIN_MAX_QUEUE_AGE", schedulerDefaults.MaxQueueAge)
	if err != nil {
		return serverConfig{}, err
	}
	schedulerStartInterval, err := nonNegativeDurationEnv("KAFKA_ADMIN_START_INTERVAL", schedulerDefaults.StartInterval)
	if err != nil {
		return serverConfig{}, err
	}

	cfg := serverConfig{
		AuthMode:                   envDefault("AUTH_MODE", ""),
		HTTPAddr:                   envDefault("HTTP_ADDR", ":8080"),
		LogLevel:                   envDefault("LOG_LEVEL", "info"),
		Version:                    version,
		PublicBase:                 envDefault("PUBLIC_BASE_URL", "http://localhost:18080"),
		DatabaseURL:                envDefault("DATABASE_URL", ""),
		CertificateVolumeDir:       envDefault("CERTIFICATE_VOLUME_DIR", ""),
		KerberosVolumeDir:          envDefault("KERBEROS_VOLUME_DIR", ""),
		KeycloakURL:                envDefault("KEYCLOAK_ISSUER_URL", ""),
		KeycloakPublicURL:          envDefault("KEYCLOAK_PUBLIC_URL", ""),
		KeycloakClientID:           envDefault("KEYCLOAK_CLIENT_ID", ""),
		OIDCEnabled:                oidcEnabled,
		OIDCSessionSecret:          envDefault("OIDC_SESSION_SECRET", ""),
		OIDCSessionTTL:             oidcSessionTTL,
		AuditIncludeOIDCEmail:      auditIncludeOIDCEmail,
		SchemaURL:                  envDefault("SCHEMA_REGISTRY_URL", ""),
		KSQLDBURL:                  envDefault("KSQLDB_URL", ""),
		KafkaConnectURL:            envDefault("KAFKA_CONNECT_URL", ""),
		KafkaConnectInstallerToken: envDefault("KAFKA_CONNECT_INSTALLER_TOKEN", ""),
		RequestLimit:               requestLimit,
		ReadinessTimeout:           readinessTimeout,
		RequireKafkaReadiness:      requireKafkaReadiness,
		RequireSchemaReadiness:     requireSchemaReadiness,
		RequireKSQLReadiness:       requireKSQLReadiness,
		TrustedProxy:               trustedProxy,
		StaticAssets:               staticAssets,
		RootSessions:               rootSessions,
		InitialClusterSeed:         initialClusterSeed,
		KafkaScheduler:             kafka.SchedulerOptions{MaxConcurrent: schedulerConcurrency, MaxQueueDepth: schedulerQueueDepth, MaxQueueAge: schedulerQueueAge, StartInterval: schedulerStartInterval},
		KafkaCluster: kafka.ClusterConfig{
			ID:               envDefault("KAFKA_CLUSTER_ID", "local-kafka"),
			Name:             envDefault("KAFKA_CLUSTER_NAME", "Local Kafka"),
			BootstrapServers: kafka.SplitBootstrapServers(envDefault("KAFKA_BOOTSTRAP_SERVERS", "kafka-1:29092,kafka-2:29092,kafka-3:29092")),
			TLSEnabled:       tlsEnabled,
			TLSServerName:    tlsServerName,
			TLSMinVersion:    tlsMinVersion,
			ClientID:         envDefault("KAFKA_CLIENT_ID", ""), RackID: envDefault("KAFKA_RACK_ID", ""), MetadataRefresh: time.Duration(metadataRefreshMS) * time.Millisecond, MetadataRetryMax: metadataRetryMax, MetadataBackoff: time.Duration(metadataBackoffMS) * time.Millisecond, DialTimeout: time.Duration(dialTimeoutMS) * time.Millisecond, ReadTimeout: time.Duration(readTimeoutMS) * time.Millisecond, WriteTimeout: time.Duration(writeTimeoutMS) * time.Millisecond,
			ProduceRequiredAcks: envDefault("KAFKA_PRODUCE_REQUIRED_ACKS", ""), ProduceIdempotence: envDefault("KAFKA_PRODUCE_IDEMPOTENCE", ""), ProduceRetryMax: produceRetryMax, ProduceRetryBackoff: time.Duration(produceRetryBackoffMS) * time.Millisecond, ProduceCompression: envDefault("KAFKA_PRODUCE_COMPRESSION", ""), ProducePartitioner: envDefault("KAFKA_PRODUCE_PARTITIONER", ""), ProduceMaxRecordBytes: produceMaxRecordBytes, ProduceMaxRequestBytes: produceMaxRequestBytes,
			SASLMechanism: envDefault("KAFKA_SASL_MECHANISM", ""),
			KafkaVersion:  envDefault("KAFKA_VERSION", "4.0.0"),
			SecretRef:     envDefault("KAFKA_SECRET_REF", ""),
			ReadOnly:      readOnly,
			Timeout:       requestLimit,
		},
	}
	if err := cfg.Validate(); err != nil {
		return serverConfig{}, err
	}
	return cfg, nil
}

func loadRootSessions() (*identity.RootSessionManager, error) {
	verifier, err := loadRootPasswordVerifier()
	if err != nil {
		return nil, err
	}
	ttl, err := durationEnv("ROOT_SESSION_TTL", 12*time.Hour)
	if err != nil {
		return nil, err
	}
	var persistVerifier func(string) error
	if path := envDefault("ROOT_PASSWORD_BCRYPT_FILE", ""); path != "" {
		persistVerifier = func(hash string) error { return replaceRootVerifierFile(path, hash) }
	}
	return identity.NewRootSessionManager(identity.RootSessionOptions{
		Verifier:        verifier,
		Secret:          []byte(envDefault("ROOT_SESSION_SECRET", "")),
		TTL:             ttl,
		PersistVerifier: persistVerifier,
	})
}

func loadRootPasswordVerifier() (identity.RootPasswordVerifier, error) {
	hash := envDefault("ROOT_PASSWORD_BCRYPT_HASH", "")
	if hash == "" {
		hash = envDefault("ROOT_PASSWORD_HASH", "")
	}
	passwordFile := envDefault("ROOT_PASSWORD_FILE", "")
	bcryptFile := envDefault("ROOT_PASSWORD_BCRYPT_FILE", "")
	password := envDefault("ROOT_PASSWORD", "")
	configured := 0
	for _, value := range []string{hash, passwordFile, bcryptFile, password} {
		if value != "" {
			configured++
		}
	}
	if configured == 0 {
		return identity.RootPasswordVerifier{}, nil
	}
	if configured > 1 {
		return identity.RootPasswordVerifier{}, fmt.Errorf("configure only one of ROOT_PASSWORD_BCRYPT_HASH, ROOT_PASSWORD_HASH, ROOT_PASSWORD_BCRYPT_FILE, ROOT_PASSWORD_FILE or ROOT_PASSWORD")
	}
	if bcryptFile != "" {
		data, err := os.ReadFile(bcryptFile)
		if err != nil {
			return identity.RootPasswordVerifier{}, fmt.Errorf("ROOT_PASSWORD_BCRYPT_FILE read failed: %w", err)
		}
		verifier, err := identity.NewRootPasswordVerifierFromHash(string(data))
		if err != nil {
			return identity.RootPasswordVerifier{}, fmt.Errorf("ROOT_PASSWORD_BCRYPT_FILE is invalid: %w", err)
		}
		return verifier, nil
	}
	if hash != "" {
		verifier, err := identity.NewRootPasswordVerifierFromHash(hash)
		if err != nil {
			return identity.RootPasswordVerifier{}, fmt.Errorf("ROOT_PASSWORD_HASH is invalid: %w", err)
		}
		return verifier, nil
	}
	if passwordFile != "" {
		data, err := os.ReadFile(passwordFile)
		if err != nil {
			return identity.RootPasswordVerifier{}, fmt.Errorf("ROOT_PASSWORD_FILE read failed: %w", err)
		}
		password = string(data)
	}
	verifier, err := identity.NewRootPasswordVerifierFromPassword(password)
	if err != nil {
		return identity.RootPasswordVerifier{}, fmt.Errorf("root password is invalid: %w", err)
	}
	return verifier, nil
}

func (c serverConfig) Validate() error {
	switch c.AuthMode {
	case "required":
		if !c.OIDCEnabled && (c.RootSessions == nil || !c.RootSessions.Available()) {
			return fmt.Errorf("AUTH_MODE=required needs OIDC_ENABLED=true or configured root credentials")
		}
		if c.DatabaseURL == "" {
			return fmt.Errorf("DATABASE_URL is required when AUTH_MODE=required")
		}
	case "development":
	default:
		return fmt.Errorf("AUTH_MODE must be required or development")
	}
	if strings.TrimSpace(c.HTTPAddr) == "" {
		return fmt.Errorf("HTTP_ADDR is required")
	}
	if c.CertificateVolumeDir != "" && !filepath.IsAbs(c.CertificateVolumeDir) {
		return fmt.Errorf("CERTIFICATE_VOLUME_DIR must be absolute")
	}
	if c.KerberosVolumeDir != "" && !filepath.IsAbs(c.KerberosVolumeDir) {
		return fmt.Errorf("KERBEROS_VOLUME_DIR must be absolute")
	}
	if _, err := parseHTTPURL("PUBLIC_BASE_URL", c.PublicBase); err != nil {
		return err
	}
	if c.KeycloakURL != "" {
		if _, err := parseHTTPURL("KEYCLOAK_ISSUER_URL", c.KeycloakURL); err != nil {
			return err
		}
	}
	if c.KeycloakPublicURL != "" {
		if _, err := parseHTTPURL("KEYCLOAK_PUBLIC_URL", c.KeycloakPublicURL); err != nil {
			return err
		}
	}
	if c.OIDCEnabled {
		if c.DatabaseURL == "" {
			return fmt.Errorf("DATABASE_URL is required when OIDC_ENABLED=true")
		}
		if c.KeycloakURL == "" {
			return fmt.Errorf("KEYCLOAK_ISSUER_URL is required when OIDC_ENABLED=true")
		}
		if c.KeycloakPublicURL == "" {
			return fmt.Errorf("KEYCLOAK_PUBLIC_URL is required when OIDC_ENABLED=true")
		}
		if c.KeycloakClientID == "" {
			return fmt.Errorf("KEYCLOAK_CLIENT_ID is required when OIDC_ENABLED=true")
		}
		if c.OIDCSessionSecret == "" {
			return fmt.Errorf("OIDC_SESSION_SECRET is required when OIDC_ENABLED=true")
		}
		if len(c.OIDCSessionSecret) < 32 {
			return fmt.Errorf("OIDC_SESSION_SECRET must contain at least 32 bytes")
		}
	}
	if c.SchemaURL != "" {
		if _, err := parseHTTPURL("SCHEMA_REGISTRY_URL", c.SchemaURL); err != nil {
			return err
		}
	}
	if c.KSQLDBURL != "" {
		if _, err := parseHTTPURL("KSQLDB_URL", c.KSQLDBURL); err != nil {
			return err
		}
	}
	if c.KafkaConnectURL != "" {
		if _, err := parseHTTPURL("KAFKA_CONNECT_URL", c.KafkaConnectURL); err != nil {
			return err
		}
	}
	if c.KafkaConnectInstallerToken != "" && len(c.KafkaConnectInstallerToken) < 32 {
		return fmt.Errorf("KAFKA_CONNECT_INSTALLER_TOKEN must contain at least 32 bytes")
	}
	if c.InitialClusterSeed {
		if err := c.KafkaCluster.Validate(); err != nil {
			return fmt.Errorf("invalid initial Kafka cluster config: %w", err)
		}
	}
	if err := c.KafkaScheduler.Validate(); err != nil {
		return err
	}
	return nil
}

func parseHTTPURL(name, value string) (*url.URL, error) {
	parsed, err := url.Parse(strings.TrimSpace(value))
	if err != nil {
		return nil, fmt.Errorf("%s is invalid: %w", name, err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, fmt.Errorf("%s must use http or https", name)
	}
	if parsed.Host == "" {
		return nil, fmt.Errorf("%s host is required", name)
	}
	if parsed.User != nil {
		return nil, fmt.Errorf("%s must not contain credentials", name)
	}
	return parsed, nil
}

func newLogger(level string) *slog.Logger {
	var slogLevel slog.Level
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "debug":
		slogLevel = slog.LevelDebug
	case "warn", "warning":
		slogLevel = slog.LevelWarn
	case "error":
		slogLevel = slog.LevelError
	default:
		slogLevel = slog.LevelInfo
	}
	return slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slogLevel}))
}

func envDefault(key, fallback string) string {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	return value
}

func boolEnv(key string, fallback bool) (bool, error) {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		return false, fmt.Errorf("%s must be a boolean: %w", key, err)
	}
	return parsed, nil
}

func durationEnv(key string, fallback time.Duration) (time.Duration, error) {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback, nil
	}
	if parsed, err := time.ParseDuration(value); err == nil {
		if parsed <= 0 {
			return 0, fmt.Errorf("%s must be greater than zero", key)
		}
		return parsed, nil
	}
	seconds, err := strconv.Atoi(value)
	if err != nil || seconds <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration or seconds value", key)
	}
	return time.Duration(seconds) * time.Second, nil
}

func positiveIntEnv(key string, fallback int) (int, error) {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer", key)
	}
	return parsed, nil
}

func nonNegativeIntEnv(key string, fallback int) (int, error) {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed < 0 {
		return 0, fmt.Errorf("%s must be a non-negative integer", key)
	}
	return parsed, nil
}

func nonNegativeDurationEnv(key string, fallback time.Duration) (time.Duration, error) {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback, nil
	}
	parsed, err := time.ParseDuration(value)
	if err != nil || parsed < 0 {
		return 0, fmt.Errorf("%s must be a non-negative duration", key)
	}
	return parsed, nil
}
