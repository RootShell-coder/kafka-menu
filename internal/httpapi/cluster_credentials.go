package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func (s Server) clusterSASLCredentials(ctx context.Context, request ClusterRequest, existing, candidate storage.Cluster) (*storage.KafkaSecret, kafka.ClusterSecret, error) {
	mechanism := candidate.SASLMechanism
	if mechanism == "" {
		if request.SASLCredentials != nil {
			return nil, kafka.ClusterSecret{}, fmt.Errorf("SASL credentials require a SASL mechanism")
		}
		return nil, kafka.ClusterSecret{}, nil
	}
	if request.SASLCredentials == nil {
		if existing.ID == "" {
			return nil, kafka.ClusterSecret{}, fmt.Errorf("SASL credentials are required when creating this cluster")
		}
		if existing.SASLMechanism != mechanism {
			return nil, kafka.ClusterSecret{}, fmt.Errorf("replace SASL credentials when changing the mechanism")
		}
		secret, err := s.loadClusterKafkaSecret(ctx, existing)
		if err != nil {
			return nil, kafka.ClusterSecret{}, err
		}
		candidateSecret, err := kafkaSecretFromStorage(secret)
		return nil, candidateSecret, err
	}

	credentials := storage.KafkaSecret{
		Username:          strings.TrimSpace(request.SASLCredentials.Username),
		Password:          request.SASLCredentials.Password,
		AuthIdentity:      strings.TrimSpace(request.SASLCredentials.AuthIdentity),
		SCRAMAuthzID:      strings.TrimSpace(request.SASLCredentials.SCRAMAuthzID),
		OAuthTokenURL:     strings.TrimSpace(request.SASLCredentials.OAuthTokenURL),
		OAuthClientID:     strings.TrimSpace(request.SASLCredentials.OAuthClientID),
		OAuthClientSecret: request.SASLCredentials.OAuthClientSecret,
		KerberosService:   strings.TrimSpace(request.SASLCredentials.KerberosService),
		KerberosRealm:     strings.TrimSpace(request.SASLCredentials.KerberosRealm),
		KerberosConfigRef: strings.TrimSpace(request.SASLCredentials.KerberosConfigRef),
		KerberosAuthType:  strings.ToLower(strings.TrimSpace(request.SASLCredentials.KerberosAuthType)),
		KerberosKeytabRef: strings.TrimSpace(request.SASLCredentials.KerberosKeytabRef),
		KerberosCCacheRef: strings.TrimSpace(request.SASLCredentials.KerberosCCacheRef),
	}
	if len(request.SASLCredentials.OAuthScopes) > 0 {
		raw, err := json.Marshal(request.SASLCredentials.OAuthScopes)
		if err != nil {
			return nil, kafka.ClusterSecret{}, fmt.Errorf("encode OAuth scopes: %w", err)
		}
		credentials.OAuthScopesJSON = string(raw)
	}
	if len(request.SASLCredentials.OAuthExtensions) > 0 {
		raw, err := json.Marshal(request.SASLCredentials.OAuthExtensions)
		if err != nil {
			return nil, kafka.ClusterSecret{}, fmt.Errorf("encode OAuth extensions: %w", err)
		}
		credentials.OAuthExtensionsJSON = string(raw)
	}
	candidateSecret, err := kafkaSecretFromStorage(credentials)
	if err != nil {
		return nil, kafka.ClusterSecret{}, err
	}
	if err := validateWebSASLCredentials(mechanism, candidateSecret); err != nil {
		return nil, kafka.ClusterSecret{}, err
	}
	if mechanism == kafka.SASLMechanismGSSAPI {
		if err := s.validateKerberosCredentialMaterials(ctx, candidateSecret); err != nil {
			return nil, kafka.ClusterSecret{}, err
		}
	}
	return &credentials, candidateSecret, nil
}

func (s Server) loadClusterKafkaSecret(ctx context.Context, cluster storage.Cluster) (storage.KafkaSecret, error) {
	if cluster.SecretRef == "" {
		return storage.KafkaSecret{}, fmt.Errorf("saved SASL credentials are missing; replace them before saving")
	}
	secret, err := s.clusters.GetKafkaSecret(ctx, cluster.SecretRef)
	if err != nil {
		return storage.KafkaSecret{}, fmt.Errorf("load saved SASL credentials: %w", err)
	}
	return secret, nil
}

func kafkaSecretFromStorage(secret storage.KafkaSecret) (kafka.ClusterSecret, error) {
	var extensions map[string]string
	var scopes []string
	if raw := strings.TrimSpace(secret.OAuthExtensionsJSON); raw != "" {
		if err := json.Unmarshal([]byte(raw), &extensions); err != nil {
			return kafka.ClusterSecret{}, fmt.Errorf("decode OAuth extensions: %w", err)
		}
	}
	if raw := strings.TrimSpace(secret.OAuthScopesJSON); raw != "" {
		if err := json.Unmarshal([]byte(raw), &scopes); err != nil {
			return kafka.ClusterSecret{}, fmt.Errorf("decode OAuth scopes: %w", err)
		}
	}
	return kafka.ClusterSecret{
		Username: secret.Username, Password: secret.Password, AuthIdentity: secret.AuthIdentity,
		SCRAMAuthzID: secret.SCRAMAuthzID, OAuthTokenURL: secret.OAuthTokenURL,
		OAuthClientID: secret.OAuthClientID, OAuthClientSecret: secret.OAuthClientSecret,
		OAuthScopes: scopes, OAuthExtensions: extensions,
		KerberosService: secret.KerberosService, KerberosRealm: secret.KerberosRealm,
		KerberosConfigRef: secret.KerberosConfigRef, KerberosAuthType: secret.KerberosAuthType,
		KerberosKeytabRef: secret.KerberosKeytabRef, KerberosCCacheRef: secret.KerberosCCacheRef,
	}, nil
}

func validateWebSASLCredentials(mechanism string, secret kafka.ClusterSecret) error {
	switch mechanism {
	case kafka.SASLMechanismPlain, kafka.SASLMechanismSCRAMSHA256, kafka.SASLMechanismSCRAMSHA512:
		if strings.TrimSpace(secret.Username) == "" || secret.Password == "" {
			return fmt.Errorf("username and password are required for %s", mechanism)
		}
	case kafka.SASLMechanismOAuthBearer:
		if strings.TrimSpace(secret.OAuthTokenURL) == "" || strings.TrimSpace(secret.OAuthClientID) == "" || secret.OAuthClientSecret == "" {
			return fmt.Errorf("token URL, client ID and client secret are required for OAUTHBEARER")
		}
	case kafka.SASLMechanismGSSAPI:
		if strings.TrimSpace(secret.Username) == "" || strings.TrimSpace(secret.KerberosRealm) == "" || strings.TrimSpace(secret.KerberosConfigRef) == "" {
			return fmt.Errorf("username, realm and managed Kerberos config are required for GSSAPI")
		}
		switch secret.KerberosAuthType {
		case "", kafka.KerberosAuthUserPassword:
			if secret.Password == "" {
				return fmt.Errorf("password is required for GSSAPI user/password authentication")
			}
		case kafka.KerberosAuthKeytab:
			if secret.KerberosKeytabRef == "" {
				return fmt.Errorf("managed keytab is required for GSSAPI keytab authentication")
			}
		case kafka.KerberosAuthCCache:
			if secret.KerberosCCacheRef == "" {
				return fmt.Errorf("managed credential cache is required for GSSAPI ccache authentication")
			}
		default:
			return fmt.Errorf("unsupported Kerberos auth type %q", secret.KerberosAuthType)
		}
	default:
		return fmt.Errorf("SASL mechanism %s is not supported by the web credentials editor", mechanism)
	}
	return nil
}

func (s Server) validateKerberosCredentialMaterials(ctx context.Context, secret kafka.ClusterSecret) error {
	if s.kerberosMaterials == nil {
		return fmt.Errorf("managed Kerberos material storage is unavailable")
	}
	checks := []struct {
		ref  string
		kind string
	}{{secret.KerberosConfigRef, "config"}}
	if secret.KerberosAuthType == kafka.KerberosAuthKeytab {
		checks = append(checks, struct{ ref, kind string }{secret.KerberosKeytabRef, "keytab"})
	}
	if secret.KerberosAuthType == kafka.KerberosAuthCCache {
		checks = append(checks, struct{ ref, kind string }{secret.KerberosCCacheRef, "ccache"})
	}
	for _, check := range checks {
		material, err := s.kerberosMaterials.GetKerberosMaterial(ctx, check.ref)
		if err != nil {
			return fmt.Errorf("managed Kerberos %s %q is unavailable", check.kind, check.ref)
		}
		if material.Kind != check.kind {
			return fmt.Errorf("managed Kerberos material %q has type %s, expected %s", check.ref, material.Kind, check.kind)
		}
	}
	return nil
}
