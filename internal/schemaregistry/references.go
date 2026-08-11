package schemaregistry

import (
	"context"
	"fmt"
	"net/url"
	"sort"
	"strings"
)

const MaxReferencedBySchemas = 32

// ListReferencedBy returns global schema IDs whose schemas reference the
// supplied subject version. The bound prevents an unexpectedly large registry
// graph from turning one WebUI selection into unbounded follow-up work.
func (s Service) ListReferencedBy(ctx context.Context, cfg Config, subject string, version int) ([]int, error) {
	subject = strings.TrimSpace(subject)
	if subject == "" {
		return nil, fmt.Errorf("schema registry subject is required")
	}
	if version <= 0 {
		return nil, fmt.Errorf("schema registry version must be positive")
	}
	var ids []int
	path := fmt.Sprintf("/subjects/%s/versions/%d/referencedby", url.PathEscape(subject), version)
	if err := s.getJSON(ctx, cfg, path, &ids); err != nil {
		return nil, err
	}
	if len(ids) > MaxReferencedBySchemas {
		return nil, fmt.Errorf("schema reference result exceeds limit of %d", MaxReferencedBySchemas)
	}
	sort.Ints(ids)
	return ids, nil
}
