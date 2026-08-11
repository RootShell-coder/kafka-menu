package kafkaconnect

import (
	"context"
	"fmt"
	"net/url"
	"sort"
)

const maxConnectorTopics = 1000

func (s Service) ConnectorTopics(ctx context.Context, cfg Config, name string) ([]string, error) {
	var response map[string]struct {
		Topics []string `json:"topics"`
	}
	path := "/connectors/" + url.PathEscape(name) + "/topics"
	if err := s.getJSON(ctx, cfg, path, &response); err != nil {
		return nil, err
	}
	item, ok := response[name]
	if !ok && len(response) == 1 {
		for _, candidate := range response {
			item = candidate
		}
	}
	if len(item.Topics) > maxConnectorTopics {
		return nil, fmt.Errorf("connector topic count exceeds %d", maxConnectorTopics)
	}
	result := append([]string(nil), item.Topics...)
	sort.Strings(result)
	return result, nil
}
