package storage

import (
	"context"
	"errors"
	"testing"
)

func TestOIDCIdentityRequiresNormalizedVerifiedEmail(t *testing.T) {
	store := &Store{}
	err := store.UpsertIdentityPrincipal(context.Background(), IdentityPrincipal{Source: "oidc:https://issuer.test", ID: "subject-1"})
	if !errors.Is(err, ErrIdentityEmailRequired) {
		t.Fatalf("error = %v", err)
	}
}
