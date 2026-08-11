package identity

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"golang.org/x/oauth2"
)

type OIDCSessionManager struct {
	mu            sync.Mutex
	oauth         oauth2.Config
	verifier      *oidc.IDTokenVerifier
	clientID      string
	logoutURL     string
	postLogoutURL string
	secret        []byte
	now           func() time.Time
	sessionTTL    time.Duration
	flowTTL       time.Duration
	httpClient    *http.Client
	includeEmail  bool
	issuerURL     string
	maxFlows      int
	maxSessions   int
	flows         map[string]oidcFlow
	sessions      map[string]OIDCSession
	expired       []ExpiredSession
}

func NewOIDCSessionManager(ctx context.Context, options OIDCOptions) (*OIDCSessionManager, error) {
	options = normalizeOIDCOptions(options)
	if err := validateOIDCOptions(options); err != nil {
		return nil, err
	}
	discoveryContext := ctx
	if options.HTTPClient != nil {
		discoveryContext = oidc.ClientContext(discoveryContext, options.HTTPClient)
	}
	if options.DiscoveryURL != options.IssuerURL {
		discoveryContext = oidc.InsecureIssuerURLContext(discoveryContext, options.IssuerURL)
	}
	provider, err := oidc.NewProvider(discoveryContext, options.DiscoveryURL)
	if err != nil {
		return nil, fmt.Errorf("discover OIDC provider: %w", err)
	}
	endpoint := provider.Endpoint()
	endpoint.AuthStyle = oauth2.AuthStyleInParams
	if options.AuthorizationURL != "" {
		endpoint.AuthURL = options.AuthorizationURL
	}
	logoutURL := options.LogoutURL
	if logoutURL == "" {
		var metadata struct {
			EndSessionEndpoint string `json:"end_session_endpoint"`
		}
		if err := provider.Claims(&metadata); err == nil {
			logoutURL = metadata.EndSessionEndpoint
		}
	}
	secret := append([]byte(nil), options.SessionSecret...)
	if len(secret) == 0 {
		secret, err = randomBytes(32)
		if err != nil {
			return nil, fmt.Errorf("generate OIDC session secret: %w", err)
		}
	}
	// Email is the mandatory, human-facing unique identity in Kafka Menu.
	scopes := []string{oidc.ScopeOpenID, "profile", "email"}
	return &OIDCSessionManager{
		oauth: oauth2.Config{
			ClientID:    options.ClientID,
			RedirectURL: options.RedirectURL,
			Endpoint:    endpoint,
			Scopes:      scopes,
		},
		verifier:      provider.VerifierContext(discoveryContext, &oidc.Config{ClientID: options.ClientID, Now: options.Now}),
		clientID:      options.ClientID,
		logoutURL:     logoutURL,
		postLogoutURL: options.PostLogoutURL,
		secret:        secret,
		now:           options.Now,
		sessionTTL:    options.SessionTTL,
		flowTTL:       options.FlowTTL,
		httpClient:    options.HTTPClient,
		includeEmail:  options.IncludeEmail,
		issuerURL:     options.IssuerURL,
		maxFlows:      options.MaxFlows,
		maxSessions:   options.MaxSessions,
		flows:         map[string]oidcFlow{},
		sessions:      map[string]OIDCSession{},
	}, nil
}

func (m *OIDCSessionManager) Available() bool {
	return m != nil && m.verifier != nil
}

func (m *OIDCSessionManager) Session(signedID string) (OIDCSession, bool) {
	if !m.Available() {
		return OIDCSession{}, false
	}
	id, ok := m.verifySignedID(signedID)
	if !ok {
		return OIDCSession{}, false
	}
	now := m.now().UTC()
	m.mu.Lock()
	defer m.mu.Unlock()
	session, ok := m.sessions[id]
	if !ok {
		return OIDCSession{}, false
	}
	if !session.ExpiresAt.After(now) {
		m.expireSessionLocked(id, session)
		return OIDCSession{}, false
	}
	return session, true
}

func (m *OIDCSessionManager) PruneExpiredSessions() []ExpiredSession {
	if m == nil {
		return nil
	}
	now := m.now().UTC()
	m.mu.Lock()
	m.cleanupExpiredLocked(now)
	expired := append([]ExpiredSession(nil), m.expired...)
	m.expired = m.expired[:0]
	m.mu.Unlock()
	return expired
}

func (m *OIDCSessionManager) expireSessionLocked(id string, session OIDCSession) {
	delete(m.sessions, id)
	m.expired = append(m.expired, ExpiredSession{AuditID: session.AuditID, Principal: session.Principal})
}

func (m *OIDCSessionManager) Logout(signedID string) bool {
	if !m.Available() {
		return false
	}
	id, ok := m.verifySignedID(signedID)
	if !ok {
		return false
	}
	m.mu.Lock()
	_, existed := m.sessions[id]
	delete(m.sessions, id)
	m.mu.Unlock()
	return existed
}

func (m *OIDCSessionManager) ActiveSessions(principal Principal) int {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cleanupExpiredLocked(m.now().UTC())
	count := 0
	for _, session := range m.sessions {
		if session.Principal == principal {
			count++
		}
	}
	return count
}

func (m *OIDCSessionManager) RevokePrincipalSessions(principal Principal) int {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	count := 0
	for id, session := range m.sessions {
		if session.Principal == principal {
			delete(m.sessions, id)
			count++
		}
	}
	return count
}

func (m *OIDCSessionManager) ProviderLogoutURL() string {
	if m == nil || m.logoutURL == "" {
		return ""
	}
	parsed, err := url.Parse(m.logoutURL)
	if err != nil {
		return ""
	}
	query := parsed.Query()
	query.Set("client_id", m.clientID)
	if m.postLogoutURL != "" {
		query.Set("post_logout_redirect_uri", m.postLogoutURL)
	}
	parsed.RawQuery = query.Encode()
	return parsed.String()
}

func (m *OIDCSessionManager) sign(id string) string {
	mac := hmac.New(sha256.New, m.secret)
	_, _ = mac.Write([]byte(id))
	return id + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func (m *OIDCSessionManager) verifySignedID(value string) (string, bool) {
	id, signature, ok := strings.Cut(value, ".")
	if !ok || id == "" || signature == "" {
		return "", false
	}
	expected := m.sign(id)
	_, expectedSignature, _ := strings.Cut(expected, ".")
	return id, hmac.Equal([]byte(signature), []byte(expectedSignature))
}

func normalizeOIDCOptions(options OIDCOptions) OIDCOptions {
	options.IssuerURL = strings.TrimRight(strings.TrimSpace(options.IssuerURL), "/")
	options.DiscoveryURL = strings.TrimRight(strings.TrimSpace(options.DiscoveryURL), "/")
	if options.DiscoveryURL == "" {
		options.DiscoveryURL = options.IssuerURL
	}
	options.AuthorizationURL = strings.TrimSpace(options.AuthorizationURL)
	options.LogoutURL = strings.TrimSpace(options.LogoutURL)
	options.ClientID = strings.TrimSpace(options.ClientID)
	options.RedirectURL = strings.TrimSpace(options.RedirectURL)
	options.PostLogoutURL = strings.TrimSpace(options.PostLogoutURL)
	if options.SessionTTL <= 0 {
		options.SessionTTL = 8 * time.Hour
	}
	if options.FlowTTL <= 0 {
		options.FlowTTL = 5 * time.Minute
	}
	if options.Now == nil {
		options.Now = time.Now
	}
	if options.MaxFlows <= 0 {
		options.MaxFlows = 4096
	}
	if options.MaxSessions <= 0 {
		options.MaxSessions = 10000
	}
	return options
}

func validateOIDCOptions(options OIDCOptions) error {
	for name, value := range map[string]string{
		"issuer URL":    options.IssuerURL,
		"discovery URL": options.DiscoveryURL,
		"redirect URL":  options.RedirectURL,
	} {
		parsed, err := url.Parse(value)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
			return fmt.Errorf("OIDC %s is invalid", name)
		}
	}
	if options.ClientID == "" {
		return fmt.Errorf("OIDC client id is required")
	}
	return nil
}
