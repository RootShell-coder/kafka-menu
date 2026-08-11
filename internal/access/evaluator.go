package access

type CredentialsMode string

const (
	CredentialsModeUnknown   CredentialsMode = ""
	CredentialsModeReadOnly  CredentialsMode = "readonly"
	CredentialsModeReadWrite CredentialsMode = "readwrite"
)

type ClusterPolicy struct {
	ReadOnly        bool
	CredentialsMode CredentialsMode
}

type EvaluationRequest struct {
	Capability    Capability
	Target        Target
	ClusterPolicy ClusterPolicy
}

type EffectiveAccess struct {
	Group        Group
	Capabilities map[Capability][]CapabilityGrant
}

func NewEffectiveAccess(group Group) EffectiveAccess {
	capabilities := map[Capability][]CapabilityGrant{}
	for _, grant := range group.Grants {
		capabilities[grant.Capability] = append(capabilities[grant.Capability], grant)
	}
	return EffectiveAccess{Group: group, Capabilities: capabilities}
}

func (e EffectiveAccess) Has(capability Capability) bool {
	return len(e.Capabilities[capability]) > 0
}

func (e EffectiveAccess) Evaluate(request EvaluationRequest) Decision {
	info, ok := LookupCapability(request.Capability)
	if !ok {
		return DenyCode("unknown_capability", "unknown capability")
	}

	grants := e.Capabilities[request.Capability]
	if len(grants) == 0 {
		return DenyCode("missing_capability", "group does not grant capability")
	}

	for _, grant := range grants {
		if grant.Matches(request.Target) {
			return e.evaluatePolicy(info, request.ClusterPolicy)
		}
	}

	return DenyCode("scope_denied", "capability scope does not match target")
}

func (e EffectiveAccess) evaluatePolicy(info CapabilityInfo, policy ClusterPolicy) Decision {
	if !info.RequiresWritableCluster {
		return Allow()
	}
	if policy.ReadOnly {
		return DenyCode("cluster_readonly", "cluster is marked read-only")
	}
	if policy.CredentialsMode == CredentialsModeReadOnly {
		return DenyCode("credentials_readonly", "cluster credentials are read-only")
	}
	return Allow()
}
