package main

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"
)

const (
	componentDir  = "/usr/share/confluent-hub-components"
	restartMarker = "/tmp/kafkamenu-connect-restart"
)

var coordinatePattern = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,120}/[A-Za-z0-9_.-]{1,160}:[A-Za-z0-9_.+-]{1,80}$`)

type installerServer struct {
	token string
	busy  chan struct{}
}

type componentMetadata struct {
	Owner   string `json:"owner"`
	Name    string `json:"name"`
	Version string `json:"version"`
}

func main() {
	token := strings.TrimSpace(os.Getenv("KAFKAMENU_CONNECT_INSTALLER_TOKEN"))
	if len(token) < 32 {
		slog.Error("KAFKAMENU_CONNECT_INSTALLER_TOKEN must contain at least 32 bytes")
		os.Exit(1)
	}
	if info, err := os.Stat(componentDir); err != nil || !info.IsDir() {
		slog.Error("Kafka Connect plugin directory is unavailable")
		os.Exit(1)
	}
	server := &installerServer{token: token, busy: make(chan struct{}, 1)}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", server.authorize(server.health))
	mux.HandleFunc("/v1/plugins", server.authorize(server.list))
	mux.HandleFunc("/v1/plugins/stage", server.authorize(server.stage))
	mux.HandleFunc("/v1/plugins/install", server.authorize(server.install))
	mux.HandleFunc("/v1/plugins/remove", server.authorize(server.remove))
	httpServer := &http.Server{
		Addr: ":8090", Handler: mux, ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 15 * time.Second, WriteTimeout: 11 * time.Minute, IdleTimeout: 30 * time.Second,
	}
	slog.Info("Kafka Connect plugin installer listening", "address", httpServer.Addr)
	if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("Kafka Connect plugin installer stopped", "error", err)
		os.Exit(1)
	}
}

func (s *installerServer) list(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed")
		return
	}
	entries, err := os.ReadDir(componentDir)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "list_failed")
		return
	}
	components := make([]componentMetadata, 0, len(entries))
	for _, entry := range entries {
		if len(components) >= 500 || !entry.IsDir() || entry.Type()&os.ModeSymlink != 0 {
			continue
		}
		metadata, err := readComponentManifest(filepath.Join(componentDir, entry.Name()))
		if err == nil && metadata.Owner != "" && metadata.Name != "" && metadata.Version != "" {
			components = append(components, metadata)
		}
	}
	sort.Slice(components, func(i, j int) bool {
		return components[i].Owner+"/"+components[i].Name < components[j].Owner+"/"+components[j].Name
	})
	writeJSON(w, http.StatusOK, map[string]any{"components": components})
}

func (s *installerServer) authorize(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		provided := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if len(provided) != len(s.token) || subtle.ConstantTimeCompare([]byte(provided), []byte(s.token)) != 1 {
			writeError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		next(w, r)
	}
}

func (s *installerServer) health(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (s *installerServer) install(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed")
		return
	}
	select {
	case s.busy <- struct{}{}:
		defer func() { <-s.busy }()
	default:
		writeError(w, http.StatusConflict, "installer_busy")
		return
	}
	input, ok := readStagedInstall(w, r)
	if !ok {
		return
	}
	archive, err := verifiedStagedArchive(input.StageID, input.Coordinate, input.SHA256)
	if err != nil {
		writeError(w, http.StatusConflict, "staged_archive_mismatch")
		return
	}
	defer os.Remove(archive.Path)
	if err := installStagedArchive(archive); err != nil {
		writeError(w, http.StatusConflict, "install_failed")
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"status": "installed", "restart_required": true})
	requestRestart()
}

func readStagedInstall(w http.ResponseWriter, r *http.Request) (stagedInstallRequest, bool) {
	r.Body = http.MaxBytesReader(w, r.Body, 16<<10)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	var input stagedInstallRequest
	if err := decoder.Decode(&input); err != nil || decoder.Decode(&struct{}{}) != io.EOF || !stageIDPattern.MatchString(input.StageID) || !coordinatePattern.MatchString(input.Coordinate) || !digestPattern.MatchString(input.SHA256) {
		writeError(w, http.StatusBadRequest, "invalid_request")
		return stagedInstallRequest{}, false
	}
	return input, true
}

func (s *installerServer) remove(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed")
		return
	}
	select {
	case s.busy <- struct{}{}:
		defer func() { <-s.busy }()
	default:
		writeError(w, http.StatusConflict, "installer_busy")
		return
	}
	coordinate, ok := readCoordinate(w, r)
	if !ok {
		return
	}
	path, err := verifiedComponentPath(coordinate)
	if errors.Is(err, os.ErrNotExist) {
		writeError(w, http.StatusNotFound, "plugin_not_installed")
		return
	}
	if err != nil {
		writeError(w, http.StatusConflict, "installed_plugin_mismatch")
		return
	}
	if err := os.RemoveAll(path); err != nil {
		writeError(w, http.StatusInternalServerError, "remove_failed")
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"status": "removed", "restart_required": true})
	requestRestart()
}

func readCoordinate(w http.ResponseWriter, r *http.Request) (string, bool) {
	r.Body = http.MaxBytesReader(w, r.Body, 8<<10)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	var input struct {
		Coordinate string `json:"coordinate"`
	}
	if err := decoder.Decode(&input); err != nil || decoder.Decode(&struct{}{}) != io.EOF {
		writeError(w, http.StatusBadRequest, "invalid_request")
		return "", false
	}
	input.Coordinate = strings.TrimSpace(input.Coordinate)
	if !coordinatePattern.MatchString(input.Coordinate) {
		writeError(w, http.StatusBadRequest, "invalid_coordinate")
		return "", false
	}
	return input.Coordinate, true
}

func verifiedComponentPath(coordinate string) (string, error) {
	return verifiedComponentPathAt(componentDir, coordinate)
}

func verifiedComponentPathAt(root, coordinate string) (string, error) {
	ownerAndName, version, ok := strings.Cut(coordinate, ":")
	owner, name, ownerOK := strings.Cut(ownerAndName, "/")
	if !ok || !ownerOK {
		return "", fmt.Errorf("invalid coordinate")
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return "", err
	}
	for _, entry := range entries {
		path := filepath.Join(root, entry.Name())
		if !entry.IsDir() || entry.Type()&os.ModeSymlink != 0 || filepath.Dir(path) != root {
			continue
		}
		manifest, manifestErr := readComponentManifest(path)
		if manifestErr == nil && manifest.Owner == owner && manifest.Name == name && manifest.Version == version {
			return path, nil
		}
	}
	return "", os.ErrNotExist
}

func readComponentManifest(path string) (componentMetadata, error) {
	file, err := os.Open(filepath.Join(path, ".kafkamenu-component.json"))
	if errors.Is(err, os.ErrNotExist) {
		return readConfluentComponentManifest(path)
	}
	if err != nil {
		return componentMetadata{}, err
	}
	defer file.Close()
	var metadata componentMetadata
	if err := json.NewDecoder(io.LimitReader(file, 64<<10)).Decode(&metadata); err != nil {
		return componentMetadata{}, err
	}
	return metadata, nil
}

func readConfluentComponentManifest(path string) (componentMetadata, error) {
	file, err := os.Open(filepath.Join(path, "manifest.json"))
	if err != nil {
		return componentMetadata{}, err
	}
	defer file.Close()
	var raw struct {
		Name    string `json:"name"`
		Version string `json:"version"`
		Owner   struct {
			Username string `json:"username"`
		} `json:"owner"`
	}
	if err := json.NewDecoder(io.LimitReader(file, 64<<10)).Decode(&raw); err != nil {
		return componentMetadata{}, err
	}
	return componentMetadata{Owner: raw.Owner.Username, Name: raw.Name, Version: raw.Version}, nil
}

func requestRestart() {
	go func() {
		time.Sleep(500 * time.Millisecond)
		if err := os.WriteFile(restartMarker, []byte(time.Now().UTC().Format(time.RFC3339Nano)), 0o600); err != nil {
			slog.Error("request Kafka Connect restart failed", "error", fmt.Errorf("write restart marker: %w", err))
		}
	}()
}

func writeError(w http.ResponseWriter, status int, code string) {
	writeJSON(w, status, map[string]any{"error": map[string]string{"code": code, "message": code}})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
