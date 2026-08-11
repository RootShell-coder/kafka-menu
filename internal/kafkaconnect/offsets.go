package kafkaconnect

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
)

const maxConnectorOffsets = 500

type ConnectorOffset struct {
	Partition map[string]any `json:"partition"`
	Offset    map[string]any `json:"offset"`
}

type ConnectorOffsets struct {
	Offsets   []ConnectorOffset `json:"offsets"`
	Total     int               `json:"total"`
	Truncated bool              `json:"truncated,omitempty"`
}

func (s Service) ConnectorStatus(ctx context.Context, cfg Config, name string) (Connector, error) {
	return s.connector(ctx, cfg, name)
}

func (s Service) GetConnectorOffsets(ctx context.Context, cfg Config, name string) (ConnectorOffsets, error) {
	var response struct {
		Offsets []ConnectorOffset `json:"offsets"`
	}
	if err := s.getJSON(ctx, cfg, connectorOffsetsPath(name), &response); err != nil {
		return ConnectorOffsets{}, err
	}
	total := len(response.Offsets)
	truncated := total > maxConnectorOffsets
	if truncated {
		response.Offsets = response.Offsets[:maxConnectorOffsets]
	}
	return ConnectorOffsets{Offsets: response.Offsets, Total: total, Truncated: truncated}, nil
}

func (s Service) AlterConnectorOffsets(ctx context.Context, cfg Config, name string, offsets []ConnectorOffset) error {
	if err := validateConnectorOffsets(offsets, false); err != nil {
		return err
	}
	return s.doJSON(ctx, cfg, http.MethodPatch, connectorOffsetsPath(name), struct {
		Offsets []ConnectorOffset `json:"offsets"`
	}{Offsets: offsets}, nil)
}

func (s Service) ResetConnectorOffsets(ctx context.Context, cfg Config, name string) error {
	return s.doJSON(ctx, cfg, http.MethodDelete, connectorOffsetsPath(name), nil, nil)
}

func validateConnectorOffsets(offsets []ConnectorOffset, allowEmpty bool) error {
	if !allowEmpty && len(offsets) == 0 {
		return fmt.Errorf("at least one connector offset is required")
	}
	if len(offsets) > maxConnectorOffsets {
		return fmt.Errorf("connector offset count exceeds %d", maxConnectorOffsets)
	}
	for index, item := range offsets {
		if len(item.Partition) == 0 || len(item.Offset) == 0 {
			return fmt.Errorf("connector offset %d requires partition and offset fields", index)
		}
	}
	return nil
}

func connectorOffsetsPath(name string) string {
	return "/connectors/" + url.PathEscape(name) + "/offsets"
}
