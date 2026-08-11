package identity

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"golang.org/x/oauth2"
)

func (m *OIDCSessionManager) BeginLogin() (string, string, error) {
	if !m.Available() {
		return "", "", fmt.Errorf("OIDC is not configured")
	}
	state, err := randomToken(32)
	if err != nil {
		return "", "", err
	}
	nonce, err := randomToken(32)
	if err != nil {
		return "", "", err
	}
	verifier := oauth2.GenerateVerifier()
	now := m.now().UTC()
	m.mu.Lock()
	m.cleanupExpiredLocked(now)
	if len(m.flows) >= m.maxFlows {
		m.mu.Unlock()
		return "", "", ErrOIDCCapacity
	}
	m.flows[state] = oidcFlow{Verifier: verifier, Nonce: nonce, ExpiresAt: now.Add(m.flowTTL)}
	m.mu.Unlock()
	return m.oauth.AuthCodeURL(state, oidc.Nonce(nonce), oauth2.S256ChallengeOption(verifier)), m.sign(state), nil
}

func (m *OIDCSessionManager) CompleteLogin(ctx context.Context, state, code, signedState string) (OIDCSession, string, error) {
	flowState, validSignature := m.verifySignedID(signedState)
	if !validSignature || flowState != state {
		return OIDCSession{}, "", ErrOIDCFlowInvalid
	}
	flow, ok := m.consumeFlow(state)
	if !ok || code == "" {
		return OIDCSession{}, "", ErrOIDCFlowInvalid
	}
	if m.httpClient != nil {
		ctx = oidc.ClientContext(ctx, m.httpClient)
	}
	token, err := m.oauth.Exchange(ctx, code, oauth2.VerifierOption(flow.Verifier))
	if err != nil {
		return OIDCSession{}, "", fmt.Errorf("exchange OIDC authorization code: %w", err)
	}
	rawIDToken, ok := token.Extra("id_token").(string)
	if !ok || rawIDToken == "" {
		return OIDCSession{}, "", ErrOIDCIDTokenMissing
	}
	idToken, err := m.verifier.Verify(ctx, rawIDToken)
	if err != nil {
		return OIDCSession{}, "", fmt.Errorf("verify OIDC ID token: %w", err)
	}
	var claims oidcClaims
	if err := idToken.Claims(&claims); err != nil {
		return OIDCSession{}, "", fmt.Errorf("decode OIDC ID token claims: %w", err)
	}
	if claims.Nonce != flow.Nonce {
		return OIDCSession{}, "", ErrOIDCNonceMismatch
	}
	if claims.Subject == "" {
		return OIDCSession{}, "", ErrOIDCSubjectMissing
	}
	email := strings.ToLower(strings.TrimSpace(claims.Email))
	if email == "" || !claims.EmailVerified {
		return OIDCSession{}, "", ErrOIDCEmailMissing
	}
	now := m.now().UTC()
	expiresAt := now.Add(m.sessionTTL)
	id, err := randomToken(32)
	if err != nil {
		return OIDCSession{}, "", err
	}
	auditID, err := randomToken(16)
	if err != nil {
		return OIDCSession{}, "", err
	}
	session := OIDCSession{
		ID:                id,
		AuditID:           auditID,
		Principal:         Principal{Source: OIDCPrincipalSource(m.issuerURL), ID: claims.Subject},
		PreferredUsername: claims.PreferredUsername,
		Email:             email,
		CreatedAt:         now,
		ExpiresAt:         expiresAt,
	}
	m.mu.Lock()
	m.cleanupExpiredLocked(now)
	if len(m.sessions) >= m.maxSessions {
		m.mu.Unlock()
		return OIDCSession{}, "", ErrOIDCCapacity
	}
	m.sessions[id] = session
	m.mu.Unlock()
	return session, m.sign(id), nil
}

func (m *OIDCSessionManager) cleanupExpiredLocked(now time.Time) {
	for key, flow := range m.flows {
		if !flow.ExpiresAt.After(now) {
			delete(m.flows, key)
		}
	}
	for key, session := range m.sessions {
		if !session.ExpiresAt.After(now) {
			m.expireSessionLocked(key, session)
		}
	}
}

func (m *OIDCSessionManager) consumeFlow(state string) (oidcFlow, bool) {
	if !m.Available() || state == "" {
		return oidcFlow{}, false
	}
	m.mu.Lock()
	flow, ok := m.flows[state]
	delete(m.flows, state)
	m.mu.Unlock()
	return flow, ok && flow.ExpiresAt.After(m.now().UTC())
}
