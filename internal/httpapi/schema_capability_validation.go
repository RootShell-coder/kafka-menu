package httpapi

import (
	"context"
	"fmt"

	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

func (s Server) validateSchemaAdvancedCapabilities(ctx context.Context, request schemaregistry.RegisterSchemaRequest) error {
	if request.Metadata == nil && request.RuleSet == nil && !request.Normalize {
		return nil
	}
	capabilities, err := s.schema.DiscoverCapabilities(ctx, s.schemaConfig(ctx))
	if err != nil {
		return fmt.Errorf("verify Schema Registry advanced capabilities: %w", err)
	}
	if request.Metadata != nil && !capabilities.MetadataAdvertised {
		return fmt.Errorf("the selected Schema Registry endpoint does not advertise metadata support")
	}
	if request.RuleSet != nil && !capabilities.RuleSetAdvertised {
		return fmt.Errorf("the selected Schema Registry endpoint does not advertise rule set support")
	}
	if request.Normalize && !capabilities.NormalizeAdvertised {
		return fmt.Errorf("the selected Schema Registry endpoint does not advertise normalization support")
	}
	return nil
}
