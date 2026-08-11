package grpcapi

import "time"

type AccessPrincipalRef struct {
	Source, ID string
}

type AccessDefinitionDiff struct {
	Added, Removed     []string
	AffectedPrincipals []AccessPrincipalRef
	DangerousExpansion bool
	Warnings           []string
}

type DiffAccessRoleRequest struct {
	Role    AccessRole
	Timeout time.Duration
}

type DiffAccessGroupRequest struct {
	Group   AccessGroup
	Timeout time.Duration
}
