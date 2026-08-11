package audit

import "testing"

func TestNewEventMapsStructuredContext(t *testing.T) {
	event := NewEvent(EventOptions{
		Identity: Identity{Source: "oidc", ID: "subject-1", Username: "alice", Email: "alice@example.test", SessionID: "session-1"},
		Request:  RequestContext{RequestID: "request-1", RemoteAddress: "192.0.2.10"},
		Access:   AccessDecision{GroupID: "admin", Capability: "cluster.manage", Code: "allowed", Reason: "capability granted"},
	})
	if event.Timestamp.IsZero() || event.PrincipalSource != "oidc" || event.PrincipalID != "subject-1" || event.PrincipalUsername != "alice" || event.PrincipalEmail != "alice@example.test" {
		t.Fatalf("unexpected audit identity: %#v", event)
	}
	if event.SessionID != "session-1" || event.RequestID != "request-1" || event.RemoteAddress != "192.0.2.10" || event.EffectiveGroupID != "admin" || event.Capability != "cluster.manage" || event.DecisionCode != "allowed" {
		t.Fatalf("unexpected audit context: %#v", event)
	}
}
