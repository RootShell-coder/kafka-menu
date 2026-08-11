package kafka

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/IBM/sarama"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/clientcredentials"
)

const defaultOAuthTokenTimeout = 10 * time.Second

type refreshableOAuthTokenProvider struct {
	tokens     oauth2.TokenSource
	extensions map[string]string
}

func newOAuthTokenProvider(secret ClusterSecret, timeout time.Duration) (*refreshableOAuthTokenProvider, error) {
	if err := validateOAuthClientCredentials(secret); err != nil {
		return nil, err
	}
	if timeout <= 0 {
		timeout = defaultOAuthTokenTimeout
	}
	httpClient := &http.Client{
		Timeout: timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return fmt.Errorf("OAuth token endpoint redirects are not allowed")
		},
	}
	ctx := context.WithValue(context.Background(), oauth2.HTTPClient, httpClient)
	config := clientcredentials.Config{
		ClientID:     strings.TrimSpace(secret.OAuthClientID),
		ClientSecret: secret.OAuthClientSecret,
		TokenURL:     strings.TrimSpace(secret.OAuthTokenURL),
		Scopes:       normalizedOAuthScopes(secret.OAuthScopes),
		AuthStyle:    oauth2.AuthStyleAutoDetect,
	}
	return &refreshableOAuthTokenProvider{
		tokens:     oauth2.ReuseTokenSourceWithExpiry(nil, config.TokenSource(ctx), 30*time.Second),
		extensions: cloneStringMap(secret.OAuthExtensions),
	}, nil
}

func validateOAuthClientCredentials(secret ClusterSecret) error {
	for _, required := range []struct{ value, field string }{
		{secret.OAuthTokenURL, "OAuth token URL"},
		{secret.OAuthClientID, "OAuth client ID"},
		{secret.OAuthClientSecret, "OAuth client secret"},
	} {
		if err := requireSecretField(required.value, required.field, SASLMechanismOAuthBearer); err != nil {
			return err
		}
	}
	parsed, err := url.ParseRequestURI(strings.TrimSpace(secret.OAuthTokenURL))
	if err != nil || parsed.Host == "" || (parsed.Scheme != "https" && parsed.Scheme != "http") || parsed.User != nil || parsed.Fragment != "" {
		return fmt.Errorf("OAuth token URL must be an absolute HTTP or HTTPS URL without user info or fragment")
	}
	seen := make(map[string]struct{}, len(secret.OAuthScopes))
	for _, scope := range secret.OAuthScopes {
		scope = strings.TrimSpace(scope)
		if scope == "" || strings.ContainsAny(scope, " \t\r\n") {
			return fmt.Errorf("OAuth scopes must be non-empty values without whitespace")
		}
		if _, exists := seen[scope]; exists {
			return fmt.Errorf("OAuth scope %q is duplicated", scope)
		}
		seen[scope] = struct{}{}
	}
	return nil
}

func normalizedOAuthScopes(scopes []string) []string {
	result := make([]string, len(scopes))
	for index, scope := range scopes {
		result[index] = strings.TrimSpace(scope)
	}
	return result
}

func (p *refreshableOAuthTokenProvider) Token() (*sarama.AccessToken, error) {
	token, err := p.tokens.Token()
	if err != nil {
		var retrieveError *oauth2.RetrieveError
		if errors.As(err, &retrieveError) {
			status := "token endpoint rejected the request"
			if retrieveError.Response != nil {
				status = retrieveError.Response.Status
			}
			if retrieveError.ErrorCode != "" {
				return nil, fmt.Errorf("retrieve OAuth access token: %s (%s)", status, retrieveError.ErrorCode)
			}
			return nil, fmt.Errorf("retrieve OAuth access token: %s", status)
		}
		return nil, fmt.Errorf("retrieve OAuth access token: request failed")
	}
	if token == nil || strings.TrimSpace(token.AccessToken) == "" {
		return nil, fmt.Errorf("retrieve OAuth access token: token endpoint returned an empty access token")
	}
	return &sarama.AccessToken{Token: token.AccessToken, Extensions: cloneStringMap(p.extensions)}, nil
}

func cloneStringMap(source map[string]string) map[string]string {
	if len(source) == 0 {
		return nil
	}
	result := make(map[string]string, len(source))
	for key, value := range source {
		result[key] = value
	}
	return result
}
