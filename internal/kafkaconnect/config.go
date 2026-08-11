package kafkaconnect

import (
	"context"
	"net/url"
)

func (s Service) GetConnectorConfig(ctx context.Context, cfg Config, name string) (map[string]string, error) {
	config := map[string]string{}
	if err := s.getJSON(ctx, cfg, "/connectors/"+url.PathEscape(name)+"/config", &config); err != nil {
		return nil, err
	}
	return config, nil
}
