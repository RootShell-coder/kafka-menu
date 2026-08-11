package httpapi

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

type schemaPreviewClaims struct {
	Principal   string `json:"principal"`
	ClusterID   string `json:"cluster_id"`
	Subject     string `json:"subject"`
	Digest      string `json:"digest"`
	BaseVersion int    `json:"base_version"`
	ExpiresAt   int64  `json:"expires_at"`
}

func (s Server) signSchemaPreview(r *http.Request, request schemaregistry.RegisterSchemaRequest, baseVersion int, expires time.Time) (string, error) {
	principal := s.currentPrincipal(r)
	claims := schemaPreviewClaims{Principal: fmt.Sprintf("%s/%s", principal.Source, principal.ID), ClusterID: s.activeCluster(r.Context()).Kafka.ID, Subject: request.Subject, Digest: schemaRequestDigest(request), BaseVersion: baseVersion, ExpiresAt: expires.Unix()}
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	mac := hmac.New(sha256.New, s.csrfSecret)
	_, _ = mac.Write(payload)
	return base64.RawURLEncoding.EncodeToString(payload) + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), nil
}

func (s Server) verifySchemaPreview(r *http.Request, token string, request schemaregistry.RegisterSchemaRequest) (schemaPreviewClaims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 2 {
		return schemaPreviewClaims{}, fmt.Errorf("schema preview token is invalid")
	}
	payload, payloadErr := base64.RawURLEncoding.DecodeString(parts[0])
	signature, signatureErr := base64.RawURLEncoding.DecodeString(parts[1])
	if payloadErr != nil || signatureErr != nil {
		return schemaPreviewClaims{}, fmt.Errorf("schema preview token is invalid")
	}
	mac := hmac.New(sha256.New, s.csrfSecret)
	_, _ = mac.Write(payload)
	if !hmac.Equal(signature, mac.Sum(nil)) {
		return schemaPreviewClaims{}, fmt.Errorf("schema preview token signature is invalid")
	}
	var claims schemaPreviewClaims
	if json.Unmarshal(payload, &claims) != nil {
		return schemaPreviewClaims{}, fmt.Errorf("schema preview token is invalid")
	}
	principal := s.currentPrincipal(r)
	if claims.Principal != fmt.Sprintf("%s/%s", principal.Source, principal.ID) || claims.ClusterID != s.activeCluster(r.Context()).Kafka.ID {
		return schemaPreviewClaims{}, fmt.Errorf("schema preview context changed")
	}
	if claims.Subject != request.Subject || claims.Digest != schemaRequestDigest(request) || time.Now().UTC().Unix() > claims.ExpiresAt {
		return schemaPreviewClaims{}, fmt.Errorf("schema source changed or preview expired")
	}
	return claims, nil
}

func schemaRequestDigest(request schemaregistry.RegisterSchemaRequest) string {
	payload, _ := json.Marshal(request)
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:])
}
