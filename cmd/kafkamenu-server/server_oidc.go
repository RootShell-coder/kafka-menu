package main

import (
	"context"
	"net/http"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/identity"
)

func openOIDCSessions(ctx context.Context, cfg serverConfig) (*identity.OIDCSessionManager, error) {
	if !cfg.OIDCEnabled {
		return nil, nil
	}
	issuer := strings.TrimRight(cfg.KeycloakPublicURL, "/")
	return identity.NewOIDCSessionManager(ctx, identity.OIDCOptions{
		IssuerURL:        issuer,
		DiscoveryURL:     cfg.KeycloakURL,
		AuthorizationURL: issuer + "/protocol/openid-connect/auth",
		LogoutURL:        issuer + "/protocol/openid-connect/logout",
		ClientID:         cfg.KeycloakClientID,
		RedirectURL:      strings.TrimRight(cfg.PublicBase, "/") + "/auth/oidc/callback",
		PostLogoutURL:    strings.TrimRight(cfg.PublicBase, "/") + "/",
		SessionSecret:    []byte(cfg.OIDCSessionSecret),
		SessionTTL:       cfg.OIDCSessionTTL,
		IncludeEmail:     cfg.AuditIncludeOIDCEmail,
		HTTPClient:       &http.Client{Timeout: cfg.RequestLimit},
	})
}
