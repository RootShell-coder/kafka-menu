package kafka

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"
	"time"
)

const integrationConnectionMatrixEnv = "KAFKAMENU_INTEGRATION_CONNECTION_MATRIX"
const integrationConnectionMatrixRequiredEnv = "KAFKAMENU_INTEGRATION_CONNECTION_MATRIX_REQUIRED"
const integrationConnectionMatrixRequiredModesEnv = "KAFKAMENU_INTEGRATION_CONNECTION_MATRIX_REQUIRED_MODES"

type connectionMatrixDocument struct {
	Cases []connectionMatrixCase `json:"cases"`
}

type connectionMatrixCase struct {
	Name           string                    `json:"name"`
	Mode           string                    `json:"mode"`
	Bootstrap      []string                  `json:"bootstrap"`
	KafkaVersion   string                    `json:"kafka_version"`
	TLSEnabled     bool                      `json:"tls_enabled,omitempty"`
	TLSServerName  string                    `json:"tls_server_name,omitempty"`
	TLSMinVersion  string                    `json:"tls_min_version,omitempty"`
	CAFile         string                    `json:"ca_file,omitempty"`
	ClientCertFile string                    `json:"client_cert_file,omitempty"`
	ClientKeyFile  string                    `json:"client_key_file,omitempty"`
	Username       string                    `json:"username,omitempty"`
	Password       string                    `json:"password,omitempty"`
	AuthIdentity   string                    `json:"auth_identity,omitempty"`
	SCRAMAuthzID   string                    `json:"scram_authz_id,omitempty"`
	OAuthTokenURL  string                    `json:"oauth_token_url,omitempty"`
	OAuthClientID  string                    `json:"oauth_client_id,omitempty"`
	OAuthSecret    string                    `json:"oauth_client_secret,omitempty"`
	OAuthScopes    []string                  `json:"oauth_scopes,omitempty"`
	Kerberos       *connectionMatrixKerberos `json:"kerberos,omitempty"`
	TimeoutMS      int                       `json:"timeout_ms,omitempty"`
	ExpectFailure  bool                      `json:"expect_failure,omitempty"`
}

type connectionMatrixKerberos struct {
	Service    string `json:"service"`
	Realm      string `json:"realm"`
	AuthType   string `json:"auth_type"`
	ConfigFile string `json:"config_file"`
	KeytabFile string `json:"keytab_file,omitempty"`
	CCacheFile string `json:"ccache_file,omitempty"`
}

type matrixSecretResolver struct{ secret ClusterSecret }

func (r matrixSecretResolver) ResolveKafkaSecret(string) (ClusterSecret, error) { return r.secret, nil }

type matrixTLSResolver struct{ testCase connectionMatrixCase }

func (r matrixTLSResolver) BuildTLSConfig(_, _, _ string) (*tls.Config, bool, error) {
	config := &tls.Config{MinVersion: tls.VersionTLS12}
	configured := false
	if r.testCase.CAFile != "" {
		pem, err := os.ReadFile(r.testCase.CAFile)
		if err != nil {
			return nil, false, fmt.Errorf("read CA material: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, false, fmt.Errorf("CA material contains no certificate")
		}
		config.RootCAs = pool
		configured = true
	}
	if r.testCase.ClientCertFile != "" || r.testCase.ClientKeyFile != "" {
		if r.testCase.ClientCertFile == "" || r.testCase.ClientKeyFile == "" {
			return nil, false, fmt.Errorf("client certificate and key must be provided together")
		}
		certificate, err := tls.LoadX509KeyPair(r.testCase.ClientCertFile, r.testCase.ClientKeyFile)
		if err != nil {
			return nil, false, fmt.Errorf("load client certificate pair: %w", err)
		}
		config.Certificates = []tls.Certificate{certificate}
		configured = true
	}
	return config, configured, nil
}

type matrixKerberosResolver struct{ kerberos *connectionMatrixKerberos }

func (r matrixKerberosResolver) ResolveKerberosPaths(_, _, _ string) (string, string, string, error) {
	if r.kerberos == nil {
		return "", "", "", fmt.Errorf("Kerberos material is not configured")
	}
	return r.kerberos.ConfigFile, r.kerberos.KeytabFile, r.kerberos.CCacheFile, nil
}

func TestIntegrationSaramaConnectionMatrix(t *testing.T) {
	path := strings.TrimSpace(os.Getenv(integrationConnectionMatrixEnv))
	if path == "" {
		if strings.EqualFold(strings.TrimSpace(os.Getenv(integrationConnectionMatrixRequiredEnv)), "true") || strings.TrimSpace(os.Getenv(integrationConnectionMatrixRequiredModesEnv)) != "" {
			t.Fatalf("%s is required when %s=true", integrationConnectionMatrixEnv, integrationConnectionMatrixRequiredEnv)
		}
		t.Skipf("set %s to a protected matrix JSON file", integrationConnectionMatrixEnv)
	}
	document := readConnectionMatrix(t, path)
	validateConnectionMatrixCoverage(t, document)
	for _, testCase := range document.Cases {
		testCase := testCase
		t.Run(testCase.Name, func(t *testing.T) {
			config, secret, factory := buildConnectionMatrixCase(t, testCase)
			service := NewService(factory)
			defer service.Close()
			timeout := 30 * time.Second
			if testCase.TimeoutMS > 0 {
				timeout = time.Duration(testCase.TimeoutMS) * time.Millisecond
			}
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			if strings.EqualFold(strings.TrimSpace(testCase.Mode), "oauthbearer") && !testCase.ExpectFailure {
				logMatrixOAuthClaims(t, secret, timeout)
			}
			info, err := service.TestConnectionWithSecret(ctx, config, secret)
			if testCase.ExpectFailure {
				if err == nil {
					t.Fatalf("%s connection unexpectedly succeeded", testCase.Mode)
				}
				assertMatrixErrorRedacted(t, err, testCase)
				return
			}
			if err != nil {
				t.Fatalf("%s connection failed: %v", testCase.Mode, err)
			}
			if len(info.Brokers) == 0 {
				t.Fatalf("%s returned no brokers", testCase.Mode)
			}
		})
	}
}

func readConnectionMatrix(t *testing.T, path string) connectionMatrixDocument {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatalf("open connection matrix: %v", err)
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	var document connectionMatrixDocument
	if err := decoder.Decode(&document); err != nil {
		t.Fatalf("decode connection matrix: %v", err)
	}
	if len(document.Cases) == 0 {
		t.Fatal("connection matrix must contain at least one case")
	}
	return document
}

func validateConnectionMatrixCoverage(t *testing.T, document connectionMatrixDocument) {
	t.Helper()
	seenNames := make(map[string]struct{}, len(document.Cases))
	seenModes := make(map[string]struct{}, len(document.Cases))
	for _, testCase := range document.Cases {
		name := strings.TrimSpace(testCase.Name)
		mode := strings.ToLower(strings.TrimSpace(testCase.Mode))
		if name == "" || mode == "" {
			t.Fatal("every connection matrix case requires name and mode")
		}
		if _, exists := seenNames[name]; exists {
			t.Fatalf("duplicate connection matrix case %q", name)
		}
		seenNames[name] = struct{}{}
		seenModes[mode] = struct{}{}
	}
	required := requiredConnectionMatrixModes()
	if len(required) == 0 {
		return
	}
	missing := make([]string, 0)
	for _, mode := range required {
		if _, exists := seenModes[mode]; !exists {
			missing = append(missing, mode)
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		t.Fatalf("required connection matrix modes are missing: %s", strings.Join(missing, ", "))
	}
}

func requiredConnectionMatrixModes() []string {
	if strings.EqualFold(strings.TrimSpace(os.Getenv(integrationConnectionMatrixRequiredEnv)), "true") {
		return []string{"plaintext", "tls", "mtls", "plain", "scram-sha-256", "scram-sha-512", "oauthbearer", "gssapi-user-password", "gssapi-keytab", "gssapi-ccache"}
	}
	raw := strings.TrimSpace(os.Getenv(integrationConnectionMatrixRequiredModesEnv))
	if raw == "" {
		return nil
	}
	seen := make(map[string]struct{})
	required := make([]string, 0)
	for _, value := range strings.Split(raw, ",") {
		mode := strings.ToLower(strings.TrimSpace(value))
		if mode == "" {
			continue
		}
		if _, exists := seen[mode]; exists {
			continue
		}
		seen[mode] = struct{}{}
		required = append(required, mode)
	}
	return required
}

func buildConnectionMatrixCase(t *testing.T, testCase connectionMatrixCase) (ClusterConfig, ClusterSecret, SaramaAdminFactory) {
	t.Helper()
	mode := strings.ToLower(strings.TrimSpace(testCase.Mode))
	config := ClusterConfig{
		ID:               "matrix-" + strings.ReplaceAll(mode, "_", "-"),
		Name:             strings.TrimSpace(testCase.Name),
		BootstrapServers: append([]string(nil), testCase.Bootstrap...),
		KafkaVersion:     strings.TrimSpace(testCase.KafkaVersion),
		TLSServerName:    strings.TrimSpace(testCase.TLSServerName),
		TLSMinVersion:    strings.TrimSpace(testCase.TLSMinVersion),
		Timeout:          25 * time.Second,
		DialTimeout:      10 * time.Second,
		ReadTimeout:      10 * time.Second,
		WriteTimeout:     10 * time.Second,
	}
	if testCase.TimeoutMS > 0 {
		timeout := time.Duration(testCase.TimeoutMS) * time.Millisecond
		config.Timeout = timeout
		config.DialTimeout = timeout
		config.ReadTimeout = timeout
		config.WriteTimeout = timeout
	}
	if testCase.TLSEnabled || mode == "tls" || mode == "mtls" {
		config.TLSEnabled = true
		config.TLSRefsOverride = true
		if testCase.CAFile != "" {
			config.TLSCARef = "matrix-ca"
		}
		if testCase.ClientCertFile != "" {
			config.TLSClientCertRef = "matrix-cert"
		}
		if testCase.ClientKeyFile != "" {
			config.TLSClientKeyRef = "matrix-key"
		}
	}
	secret := ClusterSecret{
		Username:          testCase.Username,
		Password:          testCase.Password,
		AuthIdentity:      testCase.AuthIdentity,
		SCRAMAuthzID:      testCase.SCRAMAuthzID,
		OAuthTokenURL:     testCase.OAuthTokenURL,
		OAuthClientID:     testCase.OAuthClientID,
		OAuthClientSecret: testCase.OAuthSecret,
		OAuthScopes:       append([]string(nil), testCase.OAuthScopes...),
	}
	switch mode {
	case "plaintext":
	case "tls":
	case "mtls":
		if config.TLSClientCertRef == "" || config.TLSClientKeyRef == "" {
			t.Fatal("mtls requires client_cert_file and client_key_file")
		}
	case "plain":
		config.SASLMechanism, config.SecretRef = SASLMechanismPlain, "matrix-secret"
	case "scram-sha-256":
		config.SASLMechanism, config.SecretRef = SASLMechanismSCRAMSHA256, "matrix-secret"
	case "scram-sha-512":
		config.SASLMechanism, config.SecretRef = SASLMechanismSCRAMSHA512, "matrix-secret"
	case "oauthbearer":
		config.SASLMechanism, config.SecretRef = SASLMechanismOAuthBearer, "matrix-secret"
	case "gssapi-user-password", "gssapi-keytab", "gssapi-ccache":
		if testCase.Kerberos == nil {
			t.Fatalf("%s requires kerberos settings", mode)
		}
		config.SASLMechanism, config.SecretRef = SASLMechanismGSSAPI, "matrix-secret"
		secret.KerberosService = testCase.Kerberos.Service
		secret.KerberosRealm = testCase.Kerberos.Realm
		secret.KerberosAuthType = testCase.Kerberos.AuthType
		secret.KerberosConfigRef = "matrix-krb5"
		if testCase.Kerberos.KeytabFile != "" {
			secret.KerberosKeytabRef = "matrix-keytab"
		}
		if testCase.Kerberos.CCacheFile != "" {
			secret.KerberosCCacheRef = "matrix-ccache"
		}
	default:
		t.Fatalf("unsupported connection matrix mode %q", mode)
	}
	if err := config.Validate(); err != nil {
		t.Fatalf("invalid %s config: %v", mode, err)
	}
	factory := SaramaAdminFactory{
		Secrets:  matrixSecretResolver{secret: secret},
		TLS:      matrixTLSResolver{testCase: testCase},
		Kerberos: matrixKerberosResolver{kerberos: testCase.Kerberos},
	}
	return config, secret, factory
}

func assertMatrixErrorRedacted(t *testing.T, err error, testCase connectionMatrixCase) {
	t.Helper()
	message := err.Error()
	for _, secret := range []string{testCase.Password, testCase.OAuthSecret} {
		if secret != "" && strings.Contains(message, secret) {
			t.Fatalf("%s failure exposed a credential", testCase.Name)
		}
	}
}

func logMatrixOAuthClaims(t *testing.T, secret ClusterSecret, timeout time.Duration) {
	t.Helper()
	provider, err := newOAuthTokenProvider(secret, timeout)
	if err != nil {
		t.Fatalf("create OAuth preflight provider: %v", err)
	}
	token, err := provider.Token()
	if err != nil {
		t.Fatalf("retrieve OAuth preflight token: %v", err)
	}
	parts := strings.Split(token.Token, ".")
	if len(parts) != 3 {
		t.Fatalf("OAuth endpoint returned a non-JWT access token")
	}
	var header map[string]any
	var claims map[string]any
	for index, target := range []any{&header, &claims} {
		decoded, decodeErr := base64.RawURLEncoding.DecodeString(parts[index])
		if decodeErr != nil || json.Unmarshal(decoded, target) != nil {
			t.Fatalf("OAuth endpoint returned malformed JWT metadata")
		}
	}
	t.Logf("OAuth JWT metadata: alg=%v kid=%v typ=%v iss=%v sub=%v aud=%v scope=%v azp=%v iat=%v exp=%v",
		header["alg"], header["kid"], header["typ"], claims["iss"], claims["sub"], claims["aud"], claims["scope"], claims["azp"], claims["iat"], claims["exp"])
}
