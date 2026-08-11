package kafka

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/RootShell-coder/kafka-menu/internal/secrets"
)

func TestSplitBootstrapServers(t *testing.T) {
	got := SplitBootstrapServers(" localhost:9092,broker:9093  broker:9094 ,, ")
	want := []string{"localhost:9092", "broker:9093", "broker:9094"}

	if len(got) != len(want) {
		t.Fatalf("expected %d servers, got %d: %#v", len(want), len(got), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("server %d: expected %q, got %q", i, want[i], got[i])
		}
	}
}

func TestClusterConfigValidate(t *testing.T) {
	cfg := ClusterConfig{Name: "Local", BootstrapServers: []string{"localhost:9092"}}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected config to be valid: %v", err)
	}
}

func TestClusterConfigValidateRejectsMissingBroker(t *testing.T) {
	cfg := ClusterConfig{Name: "Local"}
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected missing broker to be rejected")
	}
}

func TestNormalizeSASLMechanism(t *testing.T) {
	tests := map[string]string{
		"":              "",
		"plain":         SASLMechanismPlain,
		"sasl/plain":    SASLMechanismPlain,
		"scram_sha_512": SASLMechanismSCRAMSHA512,
		"oauth":         SASLMechanismOAuthBearer,
		"kerberos":      SASLMechanismGSSAPI,
	}
	for input, want := range tests {
		got, err := NormalizeSASLMechanism(input)
		if err != nil {
			t.Fatalf("normalize %q: %v", input, err)
		}
		if got != want {
			t.Fatalf("normalize %q = %q, want %q", input, got, want)
		}
	}
}

func TestClusterConfigValidateRequiresSecretRefForSASL(t *testing.T) {
	cfg := ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		SASLMechanism:    "PLAIN",
	}
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected missing secret ref error")
	}
}

func TestSaramaConfigUsesDefaultProtocolVersion(t *testing.T) {
	cfg, err := (SaramaAdminFactory{}).newSaramaConfig(ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
	})
	if err != nil {
		t.Fatalf("new sarama config: %v", err)
	}
	if cfg.Version != sarama.DefaultVersion || !cfg.ApiVersionsRequest {
		t.Fatalf("expected default protocol policy with API discovery, got version=%s discovery=%v", cfg.Version.String(), cfg.ApiVersionsRequest)
	}
}

func TestSaramaConfigMapsPlaintextWithoutTLSOrSASL(t *testing.T) {
	cfg, err := (SaramaAdminFactory{}).newSaramaConfig(ClusterConfig{
		Name:             "PLAINTEXT",
		BootstrapServers: []string{"localhost:9092"},
	})
	if err != nil {
		t.Fatalf("new sarama config: %v", err)
	}
	if cfg.Net.TLS.Enable || cfg.Net.TLS.Config != nil || cfg.Net.SASL.Enable || cfg.Net.SASL.Mechanism != "" {
		t.Fatalf("PLAINTEXT unexpectedly enabled transport authentication: TLS=%#v SASL=%#v", cfg.Net.TLS, cfg.Net.SASL)
	}
}

func TestSaramaConfigUsesExplicitCompatibilityCeiling(t *testing.T) {
	cfg, err := (SaramaAdminFactory{}).newSaramaConfig(ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		KafkaVersion:     "3.7.0",
	})
	if err != nil {
		t.Fatalf("new sarama config: %v", err)
	}
	want, _ := sarama.ParseKafkaVersion("3.7.0")
	if cfg.Version != want {
		t.Fatalf("compatibility version = %s, want %s", cfg.Version, want)
	}
}

func TestSaramaConfigMapsBoundedConnectionPolicy(t *testing.T) {
	cfg, err := (SaramaAdminFactory{}).newSaramaConfig(ClusterConfig{Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: 9 * time.Second, ClientID: "kafkamenu-ops", RackID: "rack-a", MetadataRefresh: time.Minute, MetadataRetryMax: 7, MetadataBackoff: 400 * time.Millisecond, DialTimeout: 2 * time.Second, ReadTimeout: 3 * time.Second, WriteTimeout: 4 * time.Second})
	if err != nil {
		t.Fatalf("new sarama config: %v", err)
	}
	if cfg.ClientID != "kafkamenu-ops" || cfg.RackID != "rack-a" || cfg.Metadata.RefreshFrequency != time.Minute || cfg.Metadata.Retry.Max != 7 || cfg.Metadata.Retry.Backoff != 400*time.Millisecond {
		t.Fatalf("unexpected metadata policy: %#v", cfg)
	}
	if cfg.Net.DialTimeout != 2*time.Second || cfg.Net.ReadTimeout != 3*time.Second || cfg.Net.WriteTimeout != 4*time.Second || cfg.Metadata.AllowAutoTopicCreation {
		t.Fatalf("unexpected network policy: %#v", cfg.Net)
	}
}

func TestClusterConfigRejectsUnsafeConnectionPolicy(t *testing.T) {
	base := ClusterConfig{Name: "Local", BootstrapServers: []string{"localhost:9092"}}
	tests := []ClusterConfig{base, base, base, base}
	tests[0].ClientID = "bad client"
	tests[1].MetadataRefresh = time.Second
	tests[2].MetadataRetryMax = 21
	tests[3].DialTimeout = time.Millisecond
	for index, cfg := range tests {
		if err := cfg.Validate(); err == nil {
			t.Fatalf("case %d: expected validation error", index)
		}
	}
}

func TestClusterConfigRejectsInvalidCompatibilityCeiling(t *testing.T) {
	err := (ClusterConfig{Name: "Local", BootstrapServers: []string{"localhost:9092"}, KafkaVersion: "latest-ish"}).Validate()
	if err == nil {
		t.Fatal("expected invalid Kafka compatibility version")
	}
}

func TestSaramaConfigMapsTLSServerNameAndMinimumVersionWithSystemTrust(t *testing.T) {
	cfg, err := (SaramaAdminFactory{}).newSaramaConfig(ClusterConfig{Name: "TLS", BootstrapServers: []string{"broker:9093"}, TLSEnabled: true, TLSServerName: "kafka.example.com", TLSMinVersion: "1.3"})
	if err != nil {
		t.Fatalf("new sarama config: %v", err)
	}
	if cfg.Net.TLS.Config == nil || cfg.Net.TLS.Config.ServerName != "kafka.example.com" || cfg.Net.TLS.Config.MinVersion != tls.VersionTLS13 || cfg.Net.TLS.Config.InsecureSkipVerify {
		t.Fatalf("unexpected TLS policy: %#v", cfg.Net.TLS.Config)
	}
}

func TestClusterConfigRejectsUnsafeTLSPolicy(t *testing.T) {
	for name, cfg := range map[string]ClusterConfig{
		"version":       {Name: "TLS", BootstrapServers: []string{"broker:9093"}, TLSEnabled: true, TLSMinVersion: "1.1"},
		"server port":   {Name: "TLS", BootstrapServers: []string{"broker:9093"}, TLSEnabled: true, TLSServerName: "broker:9093"},
		"server scheme": {Name: "TLS", BootstrapServers: []string{"broker:9093"}, TLSEnabled: true, TLSServerName: "https://broker"},
	} {
		t.Run(name, func(t *testing.T) {
			if err := cfg.Validate(); err == nil {
				t.Fatal("expected invalid TLS policy")
			}
		})
	}
}

func TestNormalizeTLSServerNameAcceptsIPv6WithoutPort(t *testing.T) {
	value, err := NormalizeTLSServerName("[2001:db8::10]")
	if err != nil || value != "2001:db8::10" {
		t.Fatalf("normalized value=%q error=%v", value, err)
	}
}

func TestSaramaConfigMapsPlainSASL(t *testing.T) {
	factory := SaramaAdminFactory{Secrets: fakeSecretResolver{
		"postgres:kafka/local": {Username: "user", Password: "pass", AuthIdentity: "admin"},
	}}
	cfg, err := factory.newSaramaConfig(ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		SASLMechanism:    "plain",
		SecretRef:        "postgres:kafka/local",
	})
	if err != nil {
		t.Fatalf("new sarama config: %v", err)
	}
	if !cfg.Net.SASL.Enable || string(cfg.Net.SASL.Mechanism) != SASLMechanismPlain {
		t.Fatalf("unexpected SASL config: %#v", cfg.Net.SASL)
	}
	if cfg.Net.SASL.User != "user" || cfg.Net.SASL.Password != "pass" || cfg.Net.SASL.AuthIdentity != "admin" {
		t.Fatalf("unexpected SASL credentials mapping: %#v", cfg.Net.SASL)
	}
}

func TestSaramaConfigMapsTLSSecrets(t *testing.T) {
	certPEM, keyPEM := testCertificatePEM(t)
	volume, err := secrets.OpenCertificateVolume(t.TempDir())
	if err != nil {
		t.Fatalf("open certificate volume: %v", err)
	}
	if err := volume.Add("team-a-ca", secrets.CertificateCA, []byte(certPEM)); err != nil {
		t.Fatalf("add certificate authority material: %v", err)
	}
	if err := volume.Add("team-a-client", secrets.CertificateClientCert, []byte(certPEM)); err != nil {
		t.Fatalf("add client certificate material: %v", err)
	}
	if err := volume.Add("team-a-client", secrets.CertificateClientKey, []byte(keyPEM)); err != nil {
		t.Fatalf("add client private key material: %v", err)
	}
	factory := SaramaAdminFactory{Secrets: fakeSecretResolver{
		"postgres:kafka/local": {
			TLSCARef:         "team-a-ca",
			TLSClientCertRef: "team-a-client",
			TLSClientKeyRef:  "team-a-client",
		},
	}, TLS: volume}
	cfg, err := factory.newSaramaConfig(ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		TLSEnabled:       true,
		SecretRef:        "postgres:kafka/local",
	})
	if err != nil {
		t.Fatalf("new sarama config: %v", err)
	}
	if !cfg.Net.TLS.Enable || cfg.Net.TLS.Config == nil {
		t.Fatalf("expected TLS config, got %#v", cfg.Net.TLS)
	}
	if cfg.Net.TLS.Config.RootCAs == nil || len(cfg.Net.TLS.Config.Certificates) != 1 {
		t.Fatalf("unexpected TLS config: %#v", cfg.Net.TLS.Config)
	}
	candidate, err := factory.newSaramaConfig(ClusterConfig{
		Name:             "Candidate",
		BootstrapServers: []string{"localhost:9092"},
		TLSEnabled:       true,
		SecretRef:        "missing-old-secret",
		TLSCARef:         "team-a-ca",
		TLSClientCertRef: "team-a-client",
		TLSClientKeyRef:  "team-a-client",
		TLSRefsOverride:  true,
	})
	if err != nil {
		t.Fatalf("new candidate sarama config: %v", err)
	}
	if candidate.Net.TLS.Config == nil || candidate.Net.TLS.Config.RootCAs == nil || len(candidate.Net.TLS.Config.Certificates) != 1 {
		t.Fatalf("candidate TLS refs were not used: %#v", candidate.Net.TLS.Config)
	}
}

func TestSaramaConfigMapsOAuthBearer(t *testing.T) {
	var requests atomic.Int32
	issuer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if err := r.ParseForm(); err != nil {
			t.Fatalf("parse token request: %v", err)
		}
		clientID, clientSecret, _ := r.BasicAuth()
		if clientID != "kafkamenu" || clientSecret != "secret" || r.Form.Get("grant_type") != "client_credentials" || r.Form.Get("scope") != "kafka.read kafka.write" {
			t.Fatalf("unexpected token request: id=%q secret=%q form=%v", clientID, clientSecret, r.Form)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"token","token_type":"Bearer","expires_in":3600}`))
	}))
	defer issuer.Close()
	factory := SaramaAdminFactory{Secrets: fakeSecretResolver{
		"postgres:kafka/local": {OAuthTokenURL: issuer.URL, OAuthClientID: "kafkamenu", OAuthClientSecret: "secret", OAuthScopes: []string{"kafka.read", "kafka.write"}, OAuthExtensions: map[string]string{"logical_cluster": "lkc"}},
	}}
	cfg, err := factory.newSaramaConfig(ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		SASLMechanism:    "oauthbearer",
		SecretRef:        "postgres:kafka/local",
	})
	if err != nil {
		t.Fatalf("new sarama config: %v", err)
	}
	token, err := cfg.Net.SASL.TokenProvider.Token()
	if err != nil {
		t.Fatalf("get token: %v", err)
	}
	if token.Token != "token" || token.Extensions["logical_cluster"] != "lkc" {
		t.Fatalf("unexpected token: %#v", token)
	}
	if _, err := cfg.Net.SASL.TokenProvider.Token(); err != nil {
		t.Fatalf("reuse token: %v", err)
	}
	if requests.Load() != 1 {
		t.Fatalf("token endpoint requests = %d, want 1", requests.Load())
	}
}

func TestSaramaConfigMapsGSSAPIAuthModes(t *testing.T) {
	tests := []struct {
		name     string
		secret   ClusterSecret
		authType int
	}{
		{name: "user password", secret: ClusterSecret{Password: "pass"}, authType: sarama.KRB5_USER_AUTH},
		{name: "keytab", secret: ClusterSecret{KerberosAuthType: KerberosAuthKeytab, KerberosKeytabRef: "client-keytab"}, authType: sarama.KRB5_KEYTAB_AUTH},
		{name: "credential cache", secret: ClusterSecret{KerberosAuthType: KerberosAuthCCache, KerberosCCacheRef: "client-ccache"}, authType: sarama.KRB5_CCACHE_AUTH},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			secret := test.secret
			secret.Username = "user"
			secret.KerberosRealm = "EXAMPLE.COM"
			secret.KerberosConfigRef = "team-krb5"
			factory := SaramaAdminFactory{Secrets: fakeSecretResolver{"postgres:kafka/local": secret}, Kerberos: fakeKerberosPathResolver{}}
			cfg, err := factory.newSaramaConfig(ClusterConfig{Name: "Local", BootstrapServers: []string{"localhost:9092"}, SASLMechanism: "kerberos", SecretRef: "postgres:kafka/local"})
			if err != nil {
				t.Fatalf("new sarama config: %v", err)
			}
			if !cfg.Net.SASL.Enable || cfg.Net.SASL.GSSAPI.AuthType != test.authType || cfg.Net.SASL.GSSAPI.ServiceName != "kafka" || cfg.Net.SASL.GSSAPI.Realm != "EXAMPLE.COM" {
				t.Fatalf("unexpected GSSAPI config: %#v", cfg.Net.SASL.GSSAPI)
			}
		})
	}
}

type fakeKerberosPathResolver struct{}

func (fakeKerberosPathResolver) ResolveKerberosPaths(configRef, keytabRef, ccacheRef string) (string, string, string, error) {
	return "/managed/" + configRef, optionalManagedPath(keytabRef), optionalManagedPath(ccacheRef), nil
}

func optionalManagedPath(ref string) string {
	if ref == "" {
		return ""
	}
	return "/managed/" + ref
}

func TestSaramaConfigMapsSCRAMMechanisms(t *testing.T) {
	for _, mechanism := range []string{SASLMechanismSCRAMSHA256, SASLMechanismSCRAMSHA512} {
		t.Run(mechanism, func(t *testing.T) {
			factory := SaramaAdminFactory{Secrets: fakeSecretResolver{
				"postgres:kafka/local": {Username: "user", Password: "pass", SCRAMAuthzID: "admin"},
			}}
			cfg, err := factory.newSaramaConfig(ClusterConfig{Name: "Local", BootstrapServers: []string{"localhost:9092"}, SASLMechanism: mechanism, SecretRef: "postgres:kafka/local"})
			if err != nil {
				t.Fatalf("new sarama config: %v", err)
			}
			if !cfg.Net.SASL.Enable || string(cfg.Net.SASL.Mechanism) != mechanism {
				t.Fatalf("unexpected SASL config: %#v", cfg.Net.SASL)
			}
			if cfg.Net.SASL.User != "user" || cfg.Net.SASL.Password != "pass" || cfg.Net.SASL.SCRAMAuthzID != "admin" {
				t.Fatalf("unexpected SCRAM credentials mapping: %#v", cfg.Net.SASL)
			}
			if cfg.Net.SASL.SCRAMClientGeneratorFunc == nil {
				t.Fatal("expected SCRAM client generator")
			}
			client := cfg.Net.SASL.SCRAMClientGeneratorFunc()
			if err := client.Begin("user", "pass", "admin"); err != nil {
				t.Fatalf("begin SCRAM: %v", err)
			}
			firstMessage, err := client.Step("")
			if err != nil {
				t.Fatalf("first SCRAM step: %v", err)
			}
			if !strings.Contains(firstMessage, "n=user") {
				t.Fatalf("unexpected SCRAM first message: %q", firstMessage)
			}
		})
	}
}

type fakeSecretResolver map[string]ClusterSecret

func (r fakeSecretResolver) ResolveKafkaSecret(ref string) (ClusterSecret, error) {
	return r[ref], nil
}

func testCertificatePEM(t *testing.T) (string, string) {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate RSA key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "kafkamenu-test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment | x509.KeyUsageCertSign,
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	certDER, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	keyDER := x509.MarshalPKCS1PrivateKey(key)

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER})
	privateKeyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: keyDER})
	return string(certPEM), string(privateKeyPEM)
}
