package httpapi

import (
	"context"

	"github.com/RootShell-coder/kafka-menu/internal/access"
)

// evaluatePrincipalAccess is the single server-side decision path used by
// route guards, mutation guards and the access simulator.
func (s Server) evaluatePrincipalAccess(ctx context.Context, principal accessPrincipal, request access.EvaluationRequest) (access.Decision, error) {
	group, err := s.effectiveGroup(ctx, principal)
	if err != nil {
		return access.Decision{}, err
	}
	return access.NewEffectiveAccess(group).Evaluate(request), nil
}
