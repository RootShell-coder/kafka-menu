package httpapi

import (
	"context"

	"github.com/RootShell-coder/kafka-menu/internal/access"
)

func (s Server) capabilityState(ctx context.Context) CapabilityState {
	principal, ok := principalFromContext(ctx)
	if !ok {
		principal = accessPrincipal{Source: "local", ID: "local-admin"}
	}

	group, err := s.effectiveGroup(ctx, principal)
	if err != nil {
		return CapabilityState{WriteReason: "effective access is unavailable"}
	}

	effective := access.NewEffectiveAccess(group)
	cluster := s.activeCluster(ctx).Kafka
	policy := access.ClusterPolicy{
		ReadOnly:        cluster.ReadOnly,
		CredentialsMode: access.CredentialsModeReadWrite,
	}
	target := access.Target{ClusterID: cluster.ID}
	read := effective.Evaluate(access.EvaluationRequest{
		Capability:    access.CapabilityClusterView,
		Target:        target,
		ClusterPolicy: policy,
	})
	write := effective.Evaluate(access.EvaluationRequest{
		Capability:    access.CapabilityMessageProduce,
		Target:        target,
		ClusterPolicy: policy,
	})
	manageClusters := effective.Evaluate(access.EvaluationRequest{
		Capability:    access.CapabilityClusterUpdate,
		Target:        target,
		ClusterPolicy: policy,
	})
	viewAudit := effective.Evaluate(access.EvaluationRequest{
		Capability:    access.CapabilityAuditView,
		Target:        target,
		ClusterPolicy: policy,
	})

	return CapabilityState{
		CanRead:           read.Allowed,
		CanWrite:          write.Allowed,
		CanManageClusters: manageClusters.Allowed,
		CanViewAudit:      viewAudit.Allowed,
		WriteReason:       write.Reason,
	}
}
