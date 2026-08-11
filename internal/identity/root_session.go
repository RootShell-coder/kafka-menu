package identity

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"golang.org/x/crypto/bcrypt"
)

const RootSessionCookieName = "kafkamenu_root_session"

var ErrRootPasswordUnavailable = errors.New("root password is not configured")
var ErrRootPasswordRotationUnavailable = errors.New("root password rotation is not configured")

type Principal struct {
	Source string
	ID     string
}

type RootPasswordVerifier struct {
	hash []byte
}

func NewRootPasswordVerifierFromHash(hash string) (RootPasswordVerifier, error) {
	hash = strings.TrimSpace(hash)
	if hash == "" {
		return RootPasswordVerifier{}, ErrRootPasswordUnavailable
	}
	if _, err := bcrypt.Cost([]byte(hash)); err != nil {
		return RootPasswordVerifier{}, err
	}
	return RootPasswordVerifier{hash: []byte(hash)}, nil
}

func NewRootPasswordVerifierFromPassword(password string) (RootPasswordVerifier, error) {
	password = strings.TrimSpace(password)
	if password == "" {
		return RootPasswordVerifier{}, ErrRootPasswordUnavailable
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return RootPasswordVerifier{}, err
	}
	return RootPasswordVerifier{hash: hash}, nil
}

func (v RootPasswordVerifier) Available() bool {
	return len(v.hash) > 0
}

func (v RootPasswordVerifier) Verify(password string) bool {
	if !v.Available() {
		return false
	}
	return bcrypt.CompareHashAndPassword(v.hash, []byte(password)) == nil
}

type RootSession struct {
	ID        string
	AuditID   string
	Principal Principal
	CreatedAt time.Time
	ExpiresAt time.Time
}

type RootSessionManager struct {
	mu              sync.Mutex
	verifier        RootPasswordVerifier
	secret          []byte
	now             func() time.Time
	ttl             time.Duration
	sessions        map[string]RootSession
	expired         []ExpiredSession
	maxSessions     int
	persistVerifier func(string) error
}

type RootSessionOptions struct {
	Verifier        RootPasswordVerifier
	Secret          []byte
	TTL             time.Duration
	Now             func() time.Time
	MaxSessions     int
	PersistVerifier func(string) error
}

func NewRootSessionManager(options RootSessionOptions) (*RootSessionManager, error) {
	ttl := options.TTL
	if ttl <= 0 {
		ttl = 12 * time.Hour
	}
	now := options.Now
	if now == nil {
		now = time.Now
	}
	secret := append([]byte(nil), options.Secret...)
	if len(secret) == 0 {
		var err error
		secret, err = randomBytes(32)
		if err != nil {
			return nil, err
		}
	}
	maxSessions := options.MaxSessions
	if maxSessions <= 0 {
		maxSessions = 1024
	}
	return &RootSessionManager{
		verifier:        options.Verifier,
		secret:          secret,
		now:             now,
		ttl:             ttl,
		sessions:        map[string]RootSession{},
		maxSessions:     maxSessions,
		persistVerifier: options.PersistVerifier,
	}, nil
}

func (m *RootSessionManager) Available() bool {
	if m == nil {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.verifier.Available()
}

func (m *RootSessionManager) RotationAvailable() bool {
	return m != nil && m.persistVerifier != nil
}

// RotatePassword persists the new bcrypt verifier before installing it and
// invalidates every existing root session. Raw passwords never leave memory.
func (m *RootSessionManager) RotatePassword(currentPassword, newPassword string) (bool, error) {
	if m == nil || m.persistVerifier == nil {
		return false, ErrRootPasswordRotationUnavailable
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.verifier.Verify(currentPassword) {
		return false, nil
	}
	next, err := NewRootPasswordVerifierFromPassword(newPassword)
	if err != nil {
		return false, err
	}
	if err := m.persistVerifier(string(next.hash)); err != nil {
		return false, fmt.Errorf("persist root password verifier: %w", err)
	}
	m.verifier = next
	for id, session := range m.sessions {
		m.expireLocked(id, session)
	}
	return true, nil
}

func (m *RootSessionManager) Login(password string) (RootSession, string, bool, error) {
	if m == nil {
		return RootSession{}, "", false, ErrRootPasswordUnavailable
	}
	id, err := randomToken(32)
	if err != nil {
		return RootSession{}, "", false, err
	}
	auditID, err := randomToken(16)
	if err != nil {
		return RootSession{}, "", false, err
	}
	now := m.now().UTC()
	session := RootSession{
		ID:        id,
		AuditID:   auditID,
		Principal: Principal{Source: "local-root", ID: "root"},
		CreatedAt: now,
		ExpiresAt: now.Add(m.ttl),
	}
	m.mu.Lock()
	if !m.verifier.Available() {
		m.mu.Unlock()
		return RootSession{}, "", false, ErrRootPasswordUnavailable
	}
	if !m.verifier.Verify(password) {
		m.mu.Unlock()
		return RootSession{}, "", false, nil
	}
	m.cleanupExpiredLocked(now)
	if len(m.sessions) >= m.maxSessions {
		m.mu.Unlock()
		return RootSession{}, "", false, fmt.Errorf("root session capacity is exhausted")
	}
	m.sessions[id] = session
	m.mu.Unlock()
	return session, m.sign(id), true, nil
}

func (m *RootSessionManager) Session(signedID string) (RootSession, bool) {
	if m == nil {
		return RootSession{}, false
	}
	id, ok := m.verifySignedID(signedID)
	if !ok {
		return RootSession{}, false
	}
	now := m.now().UTC()
	m.mu.Lock()
	defer m.mu.Unlock()
	session, ok := m.sessions[id]
	if !ok {
		return RootSession{}, false
	}
	if !session.ExpiresAt.After(now) {
		m.expireLocked(id, session)
		return RootSession{}, false
	}
	return session, true
}

func (m *RootSessionManager) PruneExpiredSessions() []ExpiredSession {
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

func (m *RootSessionManager) cleanupExpiredLocked(now time.Time) {
	for id, session := range m.sessions {
		if !session.ExpiresAt.After(now) {
			m.expireLocked(id, session)
		}
	}
}

func (m *RootSessionManager) expireLocked(id string, session RootSession) {
	delete(m.sessions, id)
	m.expired = append(m.expired, ExpiredSession{AuditID: session.AuditID, Principal: session.Principal})
}

func (m *RootSessionManager) Logout(signedID string) bool {
	if m == nil {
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

func (m *RootSessionManager) sign(id string) string {
	mac := hmac.New(sha256.New, m.secret)
	_, _ = mac.Write([]byte(id))
	signature := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return id + "." + signature
}

func (m *RootSessionManager) verifySignedID(value string) (string, bool) {
	id, signature, ok := strings.Cut(value, ".")
	if !ok || id == "" || signature == "" {
		return "", false
	}
	expected := m.sign(id)
	_, expectedSignature, _ := strings.Cut(expected, ".")
	if !hmac.Equal([]byte(signature), []byte(expectedSignature)) {
		return "", false
	}
	return id, true
}

func randomToken(size int) (string, error) {
	value, err := randomBytes(size)
	if err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(value), nil
}

func randomBytes(size int) ([]byte, error) {
	value := make([]byte, size)
	if _, err := rand.Read(value); err != nil {
		return nil, err
	}
	return value, nil
}
