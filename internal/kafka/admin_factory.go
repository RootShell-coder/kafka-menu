package kafka

import (
	"crypto/tls"
	"fmt"
	"github.com/IBM/sarama"
	"strings"
	"time"
)

type SaramaAdminFactory struct {
	Secrets  SecretResolver
	TLS      TLSConfigResolver
	Kerberos KerberosPathResolver
}

func (f SaramaAdminFactory) NewAdmin(cfg ClusterConfig) (AdminClient, error) {
	saramaConfig, err := f.newSaramaConfig(cfg)
	if err != nil {
		return nil, err
	}

	client, err := sarama.NewClient(cfg.BootstrapServers, saramaConfig)
	if err != nil {
		return nil, err
	}

	admin, err := sarama.NewClusterAdminFromClient(client)
	if err != nil {
		_ = client.Close()
		return nil, err
	}
	return saramaAdmin{admin: admin, client: client, featureTransport: saramaClusterFeatureTransport{admin: admin}}, nil
}

func (f SaramaAdminFactory) ProbeBroker(cfg ClusterConfig, address string) error {
	saramaConfig, err := f.newSaramaConfig(cfg)
	if err != nil {
		return err
	}
	broker := sarama.NewBroker(address)
	defer broker.Close()
	if err := broker.Open(saramaConfig); err != nil && err != sarama.ErrAlreadyConnected {
		return fmt.Errorf("open broker connection: %w", err)
	}
	if _, err := broker.ApiVersions(&sarama.ApiVersionsRequest{}); err != nil {
		return fmt.Errorf("request broker API versions: %w", err)
	}
	return nil
}

func (f SaramaAdminFactory) NewAdminWithSecret(cfg ClusterConfig, secret ClusterSecret) (AdminClient, error) {
	f.Secrets = staticSecretResolver{secret: secret}
	if strings.TrimSpace(cfg.SecretRef) == "" {
		cfg.SecretRef = "candidate:kafka"
	}
	return f.NewAdmin(cfg)
}

type staticSecretResolver struct{ secret ClusterSecret }

func (r staticSecretResolver) ResolveKafkaSecret(string) (ClusterSecret, error) { return r.secret, nil }

func (f SaramaAdminFactory) NewProducer(cfg ClusterConfig, manualPartition bool) (ProducerClient, error) {
	saramaConfig, err := f.newSaramaConfig(cfg)
	if err != nil {
		return nil, err
	}
	if err := configureProducer(saramaConfig, cfg, manualPartition); err != nil {
		return nil, err
	}

	producer, err := sarama.NewSyncProducer(cfg.BootstrapServers, saramaConfig)
	if err != nil {
		return nil, err
	}
	return saramaProducer{producer: producer}, nil
}

func configureProducer(saramaConfig *sarama.Config, cfg ClusterConfig, manualPartition bool) error {
	policy, err := cfg.EffectiveProducePolicy()
	if err != nil {
		return err
	}
	saramaConfig.Producer.Return.Successes = true
	saramaConfig.Producer.RequiredAcks = sarama.WaitForAll
	if policy.RequiredAcks == ProduceAcksLocal {
		saramaConfig.Producer.RequiredAcks = sarama.WaitForLocal
	}
	saramaConfig.Producer.Idempotent = policy.Idempotence == ProduceIdempotenceEnabled
	saramaConfig.Producer.Retry.Max = policy.RetryMax
	saramaConfig.Producer.Retry.Backoff = policy.RetryBackoff
	saramaConfig.Producer.MaxMessageBytes = policy.MaxRecordBytes
	saramaConfig.Producer.Compression = produceCompressionCodec(policy.Compression)
	if saramaConfig.Producer.Idempotent {
		saramaConfig.Net.MaxOpenRequests = 1
	}
	switch {
	case manualPartition || policy.Partitioner == ProducePartitionerManual:
		saramaConfig.Producer.Partitioner = sarama.NewManualPartitioner
	case policy.Partitioner == ProducePartitionerRandom:
		saramaConfig.Producer.Partitioner = sarama.NewRandomPartitioner
	default:
		saramaConfig.Producer.Partitioner = sarama.NewHashPartitioner
	}
	return nil
}

func produceCompressionCodec(value string) sarama.CompressionCodec {
	switch value {
	case ProduceCompressionGZIP:
		return sarama.CompressionGZIP
	case ProduceCompressionSnappy:
		return sarama.CompressionSnappy
	case ProduceCompressionLZ4:
		return sarama.CompressionLZ4
	case ProduceCompressionZSTD:
		return sarama.CompressionZSTD
	default:
		return sarama.CompressionNone
	}
}

func (f SaramaAdminFactory) NewMessageReader(cfg ClusterConfig) (MessageReaderClient, error) {
	saramaConfig, err := f.newSaramaConfig(cfg)
	if err != nil {
		return nil, err
	}
	saramaConfig.Consumer.Return.Errors = true

	client, err := sarama.NewClient(cfg.BootstrapServers, saramaConfig)
	if err != nil {
		return nil, err
	}

	consumer, err := sarama.NewConsumerFromClient(client)
	if err != nil {
		_ = client.Close()
		return nil, err
	}
	return saramaMessageReader{client: client, consumer: consumer}, nil
}

func (f SaramaAdminFactory) newSaramaConfig(cfg ClusterConfig) (*sarama.Config, error) {
	saramaConfig := sarama.NewConfig()
	clientID, err := NormalizeClientID(cfg.ClientID)
	if err != nil {
		return nil, err
	}
	saramaConfig.ClientID = clientID
	saramaConfig.RackID = strings.TrimSpace(cfg.RackID)
	version, err := ParseKafkaVersionPolicy(cfg.KafkaVersion)
	if err != nil {
		return nil, err
	}
	saramaConfig.Version = version
	saramaConfig.ApiVersionsRequest = true
	saramaConfig.Metadata.Timeout = cfg.Timeout
	if saramaConfig.Metadata.Timeout <= 0 {
		saramaConfig.Metadata.Timeout = 10 * time.Second
	}
	saramaConfig.Net.DialTimeout = effectiveDuration(cfg.DialTimeout, saramaConfig.Metadata.Timeout)
	saramaConfig.Net.ReadTimeout = effectiveDuration(cfg.ReadTimeout, saramaConfig.Metadata.Timeout)
	saramaConfig.Net.WriteTimeout = effectiveDuration(cfg.WriteTimeout, saramaConfig.Metadata.Timeout)
	if cfg.MetadataRefresh > 0 {
		saramaConfig.Metadata.RefreshFrequency = cfg.MetadataRefresh
	}
	if cfg.MetadataRetryMax > 0 {
		saramaConfig.Metadata.Retry.Max = cfg.MetadataRetryMax
	}
	if cfg.MetadataBackoff > 0 {
		saramaConfig.Metadata.Retry.Backoff = cfg.MetadataBackoff
	}
	saramaConfig.Metadata.AllowAutoTopicCreation = false
	saramaConfig.Admin.Timeout = saramaConfig.Metadata.Timeout

	if err := f.configureTLS(saramaConfig, cfg); err != nil {
		return nil, err
	}

	if err := f.configureSASL(saramaConfig, cfg); err != nil {
		return nil, err
	}

	return saramaConfig, nil
}

func (f SaramaAdminFactory) configureTLS(saramaConfig *sarama.Config, cfg ClusterConfig) error {
	if !cfg.TLSEnabled {
		return nil
	}

	saramaConfig.Net.TLS.Enable = true
	minimumVersion, err := ParseTLSMinimumVersion(cfg.TLSMinVersion)
	if err != nil {
		return err
	}
	serverName, err := NormalizeTLSServerName(cfg.TLSServerName)
	if err != nil {
		return err
	}
	baseTLSConfig := &tls.Config{MinVersion: minimumVersion, ServerName: serverName}
	if cfg.TLSRefsOverride {
		if cfg.TLSCARef == "" && cfg.TLSClientCertRef == "" && cfg.TLSClientKeyRef == "" {
			saramaConfig.Net.TLS.Config = baseTLSConfig
			return nil
		}
		if f.TLS == nil {
			return fmt.Errorf("TLS material resolver is not configured")
		}
		tlsConfig, _, err := f.TLS.BuildTLSConfig(cfg.TLSCARef, cfg.TLSClientCertRef, cfg.TLSClientKeyRef)
		if err != nil {
			return err
		}
		tlsConfig = tlsConfig.Clone()
		tlsConfig.MinVersion = minimumVersion
		tlsConfig.ServerName = baseTLSConfig.ServerName
		saramaConfig.Net.TLS.Config = tlsConfig
		return nil
	}
	if strings.TrimSpace(cfg.SecretRef) == "" {
		saramaConfig.Net.TLS.Config = baseTLSConfig
		return nil
	}
	if f.Secrets == nil {
		return fmt.Errorf("secret resolver is not configured for TLS settings")
	}

	secret, err := f.Secrets.ResolveKafkaSecret(cfg.SecretRef)
	if err != nil {
		return fmt.Errorf("resolve kafka TLS secret %q: %w", cfg.SecretRef, err)
	}
	if secret.TLSCARef == "" && secret.TLSClientCertRef == "" && secret.TLSClientKeyRef == "" {
		saramaConfig.Net.TLS.Config = baseTLSConfig
		return nil
	}
	if f.TLS == nil {
		return fmt.Errorf("TLS material resolver is not configured")
	}
	tlsConfig, configured, err := f.TLS.BuildTLSConfig(
		secret.TLSCARef,
		secret.TLSClientCertRef,
		secret.TLSClientKeyRef,
	)
	if err != nil {
		return err
	}
	if configured {
		tlsConfig = tlsConfig.Clone()
		tlsConfig.MinVersion = minimumVersion
		tlsConfig.ServerName = baseTLSConfig.ServerName
		saramaConfig.Net.TLS.Config = tlsConfig
	} else {
		saramaConfig.Net.TLS.Config = baseTLSConfig
	}
	return nil
}

func (f SaramaAdminFactory) configureSASL(saramaConfig *sarama.Config, cfg ClusterConfig) error {
	mechanism, err := NormalizeSASLMechanism(cfg.SASLMechanism)
	if err != nil {
		return err
	}
	if mechanism == "" {
		return nil
	}
	if strings.TrimSpace(cfg.SecretRef) == "" {
		return fmt.Errorf("secret reference is required for SASL mechanism %s", mechanism)
	}
	if f.Secrets == nil {
		return fmt.Errorf("secret resolver is not configured for SASL mechanism %s", mechanism)
	}

	secret, err := f.Secrets.ResolveKafkaSecret(cfg.SecretRef)
	if err != nil {
		return fmt.Errorf("resolve kafka secret %q: %w", cfg.SecretRef, err)
	}

	saramaConfig.Net.SASL.Enable = true
	saramaConfig.Net.SASL.Handshake = true
	saramaConfig.Net.SASL.Mechanism = sarama.SASLMechanism(mechanism)

	switch mechanism {
	case SASLMechanismPlain:
		if err := requireSecretField(secret.Username, "username", mechanism); err != nil {
			return err
		}
		if err := requireSecretField(secret.Password, "password", mechanism); err != nil {
			return err
		}
		saramaConfig.Net.SASL.User = secret.Username
		saramaConfig.Net.SASL.Password = secret.Password
		saramaConfig.Net.SASL.AuthIdentity = secret.AuthIdentity
	case SASLMechanismOAuthBearer:
		provider, err := newOAuthTokenProvider(secret, saramaConfig.Net.DialTimeout)
		if err != nil {
			return err
		}
		saramaConfig.Net.SASL.TokenProvider = provider
	case SASLMechanismGSSAPI:
		if err := configureGSSAPI(saramaConfig, secret, f.Kerberos); err != nil {
			return err
		}
	case SASLMechanismSCRAMSHA256, SASLMechanismSCRAMSHA512:
		if err := requireSecretField(secret.Username, "username", mechanism); err != nil {
			return err
		}
		if err := requireSecretField(secret.Password, "password", mechanism); err != nil {
			return err
		}
		generator, err := newSCRAMClientGenerator(mechanism)
		if err != nil {
			return err
		}
		saramaConfig.Net.SASL.User = secret.Username
		saramaConfig.Net.SASL.Password = secret.Password
		saramaConfig.Net.SASL.SCRAMAuthzID = secret.SCRAMAuthzID
		saramaConfig.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient {
			return generator()
		}
	default:
		return fmt.Errorf("unsupported SASL mechanism %q", mechanism)
	}
	return nil
}

func configureGSSAPI(saramaConfig *sarama.Config, secret ClusterSecret, resolver KerberosPathResolver) error {
	mechanism := SASLMechanismGSSAPI
	if err := requireSecretField(secret.Username, "username", mechanism); err != nil {
		return err
	}
	if err := requireSecretField(secret.KerberosRealm, "kerberos realm", mechanism); err != nil {
		return err
	}
	if resolver == nil {
		return fmt.Errorf("managed kerberos material resolver is not configured")
	}
	configPath, keytabPath, ccachePath, err := resolver.ResolveKerberosPaths(secret.KerberosConfigRef, secret.KerberosKeytabRef, secret.KerberosCCacheRef)
	if err != nil {
		return err
	}

	saramaConfig.Net.SASL.GSSAPI.ServiceName = strings.TrimSpace(secret.KerberosService)
	if saramaConfig.Net.SASL.GSSAPI.ServiceName == "" {
		saramaConfig.Net.SASL.GSSAPI.ServiceName = "kafka"
	}
	saramaConfig.Net.SASL.GSSAPI.Username = secret.Username
	saramaConfig.Net.SASL.GSSAPI.Password = secret.Password
	saramaConfig.Net.SASL.GSSAPI.Realm = secret.KerberosRealm
	saramaConfig.Net.SASL.GSSAPI.KerberosConfigPath = configPath
	saramaConfig.Net.SASL.GSSAPI.KeyTabPath = keytabPath
	saramaConfig.Net.SASL.GSSAPI.CCachePath = ccachePath

	switch strings.ToLower(strings.TrimSpace(secret.KerberosAuthType)) {
	case "", KerberosAuthUserPassword:
		if err := requireSecretField(secret.Password, "password", mechanism); err != nil {
			return err
		}
		saramaConfig.Net.SASL.GSSAPI.AuthType = sarama.KRB5_USER_AUTH
	case KerberosAuthKeytab:
		if err := requireSecretField(secret.KerberosKeytabRef, "kerberos keytab reference", mechanism); err != nil {
			return err
		}
		saramaConfig.Net.SASL.GSSAPI.AuthType = sarama.KRB5_KEYTAB_AUTH
	case KerberosAuthCCache:
		if err := requireSecretField(secret.KerberosCCacheRef, "kerberos credential cache reference", mechanism); err != nil {
			return err
		}
		saramaConfig.Net.SASL.GSSAPI.AuthType = sarama.KRB5_CCACHE_AUTH
	default:
		return fmt.Errorf("unsupported kerberos auth type %q", secret.KerberosAuthType)
	}
	return nil
}
