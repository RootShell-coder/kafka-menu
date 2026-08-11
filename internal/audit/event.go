package audit

import (
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type Identity struct {
	Source    string
	ID        string
	Username  string
	Email     string
	SessionID string
}

type RequestContext struct {
	RequestID     string
	RemoteAddress string
}

type AccessDecision struct {
	GroupID    string
	Capability string
	Code       string
	Reason     string
}

type EventOptions struct {
	Timestamp time.Time
	Identity  Identity
	Request   RequestContext
	Access    AccessDecision
}

func NewEvent(options EventOptions) storage.AuditEvent {
	timestamp := options.Timestamp
	if timestamp.IsZero() {
		timestamp = time.Now().UTC()
	}
	return storage.AuditEvent{
		Timestamp:         timestamp.UTC(),
		PrincipalSource:   options.Identity.Source,
		PrincipalID:       options.Identity.ID,
		PrincipalUsername: options.Identity.Username,
		PrincipalEmail:    options.Identity.Email,
		SessionID:         options.Identity.SessionID,
		RequestID:         options.Request.RequestID,
		RemoteAddress:     options.Request.RemoteAddress,
		EffectiveGroupID:  options.Access.GroupID,
		Capability:        options.Access.Capability,
		DecisionCode:      options.Access.Code,
		DecisionReason:    options.Access.Reason,
	}
}
