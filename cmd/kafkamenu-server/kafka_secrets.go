package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type storageKafkaSecretResolver struct {
	store *storage.Store
}

func newKafkaSecretResolver(store *storage.Store) kafka.SecretResolver {
	if store == nil {
		return nil
	}
	return storageKafkaSecretResolver{store: store}
}

func (r storageKafkaSecretResolver) ResolveKafkaSecret(ref string) (kafka.ClusterSecret, error) {
	secret, err := r.store.GetKafkaSecret(context.Background(), strings.TrimSpace(ref))
	if err != nil {
		return kafka.ClusterSecret{}, fmt.Errorf("load Kafka secret: %w", err)
	}
	return clusterSecretFromStorage(secret)
}

func clusterSecretFromStorage(secret storage.KafkaSecret) (kafka.ClusterSecret, error) {
	var extensions map[string]string
	var scopes []string
	if raw := strings.TrimSpace(secret.OAuthExtensionsJSON); raw != "" {
		if err := json.Unmarshal([]byte(raw), &extensions); err != nil {
			return kafka.ClusterSecret{}, fmt.Errorf("decode Kafka OAuth extensions: %w", err)
		}
	}
	if raw := strings.TrimSpace(secret.OAuthScopesJSON); raw != "" {
		if err := json.Unmarshal([]byte(raw), &scopes); err != nil {
			return kafka.ClusterSecret{}, fmt.Errorf("decode Kafka OAuth scopes: %w", err)
		}
	}
	return kafka.ClusterSecret{
		Username:          secret.Username,
		Password:          secret.Password,
		AuthIdentity:      secret.AuthIdentity,
		SCRAMAuthzID:      secret.SCRAMAuthzID,
		OAuthTokenURL:     secret.OAuthTokenURL,
		OAuthClientID:     secret.OAuthClientID,
		OAuthClientSecret: secret.OAuthClientSecret,
		OAuthScopes:       scopes,
		OAuthExtensions:   extensions,
		TLSCARef:          secret.TLSCARef,
		TLSClientCertRef:  secret.TLSClientCertRef,
		TLSClientKeyRef:   secret.TLSClientKeyRef,
		KerberosService:   secret.KerberosService,
		KerberosRealm:     secret.KerberosRealm,
		KerberosConfigRef: secret.KerberosConfigRef,
		KerberosAuthType:  secret.KerberosAuthType,
		KerberosKeytabRef: secret.KerberosKeytabRef,
		KerberosCCacheRef: secret.KerberosCCacheRef,
	}, nil
}
