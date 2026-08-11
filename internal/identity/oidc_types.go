package identity

import (
	"encoding/base64"
	"errors"
	"net/http"
	"time"
)

const OIDCSessionCookieName = "kafkamenu_oidc_session"

var (
	ErrOIDCFlowInvalid    = errors.New("OIDC login flow is missing, expired or already used")
	ErrOIDCIDTokenMissing = errors.New("OIDC token response does not contain an ID token")
	ErrOIDCNonceMismatch  = errors.New("OIDC nonce does not match")
	ErrOIDCSubjectMissing = errors.New("OIDC subject is missing")
	ErrOIDCEmailMissing   = errors.New("OIDC verified email is required")
	ErrOIDCCapacity       = errors.New("OIDC login capacity is exhausted")
)

type OIDCOptions struct {
	IssuerURL        string
	DiscoveryURL     string
	AuthorizationURL string
	LogoutURL        string
	ClientID         string
	RedirectURL      string
	PostLogoutURL    string
	SessionSecret    []byte
	SessionTTL       time.Duration
	FlowTTL          time.Duration
	IncludeEmail     bool
	HTTPClient       *http.Client
	Now              func() time.Time
	MaxFlows         int
	MaxSessions      int
}

func OIDCPrincipalSource(issuer string) string {
	return "oidc:" + base64.RawURLEncoding.EncodeToString([]byte(issuer))
}

func IsOIDCPrincipalSource(source string) bool {
	return len(source) > len("oidc:") && source[:len("oidc:")] == "oidc:"
}

type OIDCSession struct {
	ID                string
	AuditID           string
	Principal         Principal
	PreferredUsername string
	Email             string
	CreatedAt         time.Time
	ExpiresAt         time.Time
}

type oidcFlow struct {
	Verifier  string
	Nonce     string
	ExpiresAt time.Time
}

type oidcClaims struct {
	Subject           string `json:"sub"`
	Nonce             string `json:"nonce"`
	PreferredUsername string `json:"preferred_username"`
	Email             string `json:"email"`
	EmailVerified     bool   `json:"email_verified"`
}
