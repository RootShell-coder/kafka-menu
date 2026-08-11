package kafka

import (
	"crypto/tls"
	"fmt"
	"strings"
)

const (
	SASLMechanismPlain       = "PLAIN"
	SASLMechanismSCRAMSHA256 = "SCRAM-SHA-256"
	SASLMechanismSCRAMSHA512 = "SCRAM-SHA-512"
	SASLMechanismOAuthBearer = "OAUTHBEARER"
	SASLMechanismGSSAPI      = "GSSAPI"

	KerberosAuthUserPassword = "user-password"
	KerberosAuthKeytab       = "keytab"
	KerberosAuthCCache       = "ccache"
)

type ClusterSecret struct {
	Username          string
	Password          string
	AuthIdentity      string
	SCRAMAuthzID      string
	OAuthTokenURL     string
	OAuthClientID     string
	OAuthClientSecret string
	OAuthScopes       []string
	OAuthExtensions   map[string]string
	TLSCARef          string
	TLSClientCertRef  string
	TLSClientKeyRef   string
	KerberosService   string
	KerberosRealm     string
	KerberosConfigRef string
	KerberosAuthType  string
	KerberosKeytabRef string
	KerberosCCacheRef string
}

type SecretResolver interface {
	ResolveKafkaSecret(ref string) (ClusterSecret, error)
}

// TLSConfigResolver is an internal boundary for server-managed certificate
// material. It deliberately returns a ready TLS config instead of raw PEM.
type TLSConfigResolver interface {
	BuildTLSConfig(caRef, clientCertRef, clientKeyRef string) (*tls.Config, bool, error)
}

type KerberosPathResolver interface {
	ResolveKerberosPaths(configRef, keytabRef, ccacheRef string) (configPath, keytabPath, ccachePath string, err error)
}

func NormalizeSASLMechanism(value string) (string, error) {
	normalized := strings.ToUpper(strings.TrimSpace(value))
	normalized = strings.ReplaceAll(normalized, "_", "-")
	normalized = strings.ReplaceAll(normalized, "SASL/", "")
	switch normalized {
	case "", "NONE":
		return "", nil
	case "PLAIN":
		return SASLMechanismPlain, nil
	case "SCRAM-SHA-256", "SCRAMSHA256":
		return SASLMechanismSCRAMSHA256, nil
	case "SCRAM-SHA-512", "SCRAMSHA512":
		return SASLMechanismSCRAMSHA512, nil
	case "OAUTHBEARER", "OAUTH-BEARER", "OAUTH":
		return SASLMechanismOAuthBearer, nil
	case "GSSAPI", "KERBEROS":
		return SASLMechanismGSSAPI, nil
	default:
		return "", fmt.Errorf("unsupported SASL mechanism %q", value)
	}
}

func SupportedSASLMechanisms() []string {
	return []string{
		SASLMechanismPlain,
		SASLMechanismSCRAMSHA256,
		SASLMechanismSCRAMSHA512,
		SASLMechanismOAuthBearer,
		SASLMechanismGSSAPI,
	}
}

func requireSecretField(value, field, mechanism string) error {
	if strings.TrimSpace(value) == "" {
		return fmt.Errorf("%s is required for SASL mechanism %s", field, mechanism)
	}
	return nil
}
