package storage

import "errors"

var ErrNotFound = errors.New("not found")

var ErrCertificateMaterialInUse = errors.New("certificate material is in use")
var ErrKerberosMaterialInUse = errors.New("kerberos material is in use")
var ErrClusterDisabled = errors.New("cluster is disabled")
var ErrAccessRoleImmutable = errors.New("access role is immutable")
var ErrAccessRoleInUse = errors.New("access role is used by role sets")
var ErrAccessDefinitionConflict = errors.New("access definition was changed concurrently")
var ErrIdentityEmailRequired = errors.New("verified email is required for OIDC identity")
var ErrIdentityEmailConflict = errors.New("verified email is already used by another OIDC identity")
