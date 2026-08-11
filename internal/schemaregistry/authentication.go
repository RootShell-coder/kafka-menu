package schemaregistry

import (
	"fmt"
	"net/http"
	"strings"
)

func applyAuthentication(request *http.Request, cfg Config) error {
	switch strings.TrimSpace(cfg.AuthType) {
	case "":
		if cfg.Username != "" || cfg.Password != "" || cfg.BearerToken != "" {
			return fmt.Errorf("schema registry credentials require an auth type")
		}
	case "basic":
		if strings.TrimSpace(cfg.Username) == "" || cfg.Password == "" || cfg.BearerToken != "" {
			return fmt.Errorf("schema registry basic authentication requires username and password only")
		}
		request.SetBasicAuth(cfg.Username, cfg.Password)
	case "bearer":
		if cfg.Username != "" || cfg.Password != "" || cfg.BearerToken == "" {
			return fmt.Errorf("schema registry bearer authentication requires token only")
		}
		request.Header.Set("Authorization", "Bearer "+cfg.BearerToken)
	default:
		return fmt.Errorf("unsupported schema registry authentication type")
	}
	return nil
}
