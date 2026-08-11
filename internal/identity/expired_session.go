package identity

// ExpiredSession identifies server-side state that may be removed after expiry.
// It never contains a signed cookie, bearer token, or OIDC token.
type ExpiredSession struct {
	AuditID   string
	Principal Principal
}
