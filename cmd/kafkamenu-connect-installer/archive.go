package main

import (
	"archive/zip"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

const (
	maxArchiveBytes         int64  = 512 << 20
	maxArchiveEntries              = 10_000
	maxExpandedArchiveBytes uint64 = 2 << 30
	stagingDir                     = "/tmp/kafkamenu-connect-plugin-staging"
)

var (
	stageIDPattern = regexp.MustCompile(`^[a-f0-9]{32}$`)
	digestPattern  = regexp.MustCompile(`^[a-f0-9]{64}$`)
)

type stagedArchive struct {
	StageID  string
	Path     string
	SHA256   string
	Metadata componentMetadata
}

type stagedInstallRequest struct {
	StageID    string `json:"stage_id"`
	Coordinate string `json:"coordinate"`
	SHA256     string `json:"sha256"`
}

func (s *installerServer) stage(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed")
		return
	}
	metadata := componentMetadata{Owner: strings.TrimSpace(r.Header.Get("X-Kafkamenu-Plugin-Owner")), Name: strings.TrimSpace(r.Header.Get("X-Kafkamenu-Plugin-Name")), Version: strings.TrimSpace(r.Header.Get("X-Kafkamenu-Plugin-Version"))}
	if !coordinatePattern.MatchString(metadata.Owner + "/" + metadata.Name + ":" + metadata.Version) {
		writeError(w, http.StatusBadRequest, "invalid_plugin_metadata")
		return
	}
	if err := os.MkdirAll(stagingDir, 0o700); err != nil {
		writeError(w, http.StatusInternalServerError, "stage_failed")
		return
	}
	cleanupStagedArchives()
	stageID, err := randomStageID()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "stage_failed")
		return
	}
	path := filepath.Join(stagingDir, stageID+".zip")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "stage_failed")
		return
	}
	hash := sha256.New()
	written, copyErr := io.Copy(io.MultiWriter(file, hash), io.LimitReader(r.Body, maxArchiveBytes+1))
	closeErr := file.Close()
	if copyErr != nil || closeErr != nil || written == 0 || written > maxArchiveBytes {
		_ = os.Remove(path)
		writeError(w, http.StatusRequestEntityTooLarge, "invalid_plugin_archive")
		return
	}
	manifest, err := inspectPluginArchive(path, written)
	if err != nil {
		_ = os.Remove(path)
		writeError(w, http.StatusBadRequest, "invalid_plugin_archive")
		return
	}
	if manifest != nil && (manifest.Owner != metadata.Owner || manifest.Name != metadata.Name || manifest.Version != metadata.Version) {
		_ = os.Remove(path)
		writeError(w, http.StatusConflict, "plugin_manifest_mismatch")
		return
	}
	digest := hex.EncodeToString(hash.Sum(nil))
	writeJSON(w, http.StatusCreated, map[string]any{"stage_id": stageID, "sha256": digest, "size_bytes": written, "owner": metadata.Owner, "name": metadata.Name, "version": metadata.Version})
}

func inspectPluginArchive(path string, size int64) (*componentMetadata, error) {
	reader, err := zip.OpenReader(path)
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	if len(reader.File) == 0 || len(reader.File) > maxArchiveEntries {
		return nil, fmt.Errorf("invalid entry count")
	}
	var expanded uint64
	var metadata *componentMetadata
	hasJAR := false
	for _, entry := range reader.File {
		clean := filepath.ToSlash(filepath.Clean(entry.Name))
		if strings.HasPrefix(clean, "../") || strings.HasPrefix(clean, "/") || strings.Contains(clean, ":") {
			return nil, fmt.Errorf("unsafe archive path")
		}
		if entry.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("archive symlinks are not allowed")
		}
		expanded += entry.UncompressedSize64
		if expanded > maxExpandedArchiveBytes || entry.UncompressedSize64 > maxExpandedArchiveBytes {
			return nil, fmt.Errorf("expanded archive too large")
		}
		hasJAR = hasJAR || !entry.FileInfo().IsDir() && strings.EqualFold(filepath.Ext(clean), ".jar")
		if filepath.Base(clean) != "manifest.json" || metadata != nil {
			continue
		}
		value, err := readArchiveManifest(entry)
		if err != nil {
			return nil, err
		}
		metadata = &value
	}
	if !hasJAR || size <= 0 {
		return nil, fmt.Errorf("archive contains no plugin JAR")
	}
	if metadata != nil && (metadata.Owner == "" || metadata.Name == "" || metadata.Version == "" || !coordinatePattern.MatchString(metadata.Owner+"/"+metadata.Name+":"+metadata.Version)) {
		return nil, fmt.Errorf("manifest invalid")
	}
	return metadata, nil
}

func readArchiveManifest(entry *zip.File) (componentMetadata, error) {
	if entry.UncompressedSize64 > 64<<10 {
		return componentMetadata{}, fmt.Errorf("manifest too large")
	}
	reader, err := entry.Open()
	if err != nil {
		return componentMetadata{}, err
	}
	defer reader.Close()
	var raw struct {
		Name    string `json:"name"`
		Version string `json:"version"`
		Owner   struct {
			Username string `json:"username"`
		} `json:"owner"`
	}
	if err := json.NewDecoder(io.LimitReader(reader, 64<<10)).Decode(&raw); err != nil {
		return componentMetadata{}, err
	}
	return componentMetadata{Owner: raw.Owner.Username, Name: raw.Name, Version: raw.Version}, nil
}

func verifiedStagedArchive(stageID, coordinate, digest string) (stagedArchive, error) {
	path := filepath.Join(stagingDir, stageID+".zip")
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Size() <= 0 || info.Size() > maxArchiveBytes {
		return stagedArchive{}, fmt.Errorf("staged archive unavailable")
	}
	file, err := os.Open(path)
	if err != nil {
		return stagedArchive{}, err
	}
	hash := sha256.New()
	_, copyErr := io.Copy(hash, file)
	_ = file.Close()
	manifest, inspectErr := inspectPluginArchive(path, info.Size())
	ownerAndName, version, _ := strings.Cut(coordinate, ":")
	owner, name, _ := strings.Cut(ownerAndName, "/")
	metadata := componentMetadata{Owner: owner, Name: name, Version: version}
	if copyErr != nil || inspectErr != nil || hex.EncodeToString(hash.Sum(nil)) != digest || manifest != nil && *manifest != metadata {
		return stagedArchive{}, fmt.Errorf("staged archive mismatch")
	}
	return stagedArchive{StageID: stageID, Path: path, SHA256: digest, Metadata: metadata}, nil
}

func installStagedArchive(archive stagedArchive) error {
	reader, err := zip.OpenReader(archive.Path)
	if err != nil {
		return err
	}
	defer reader.Close()
	temporary, err := os.MkdirTemp(componentDir, ".kafkamenu-plugin-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(temporary)
	for _, entry := range reader.File {
		clean := filepath.Clean(filepath.FromSlash(entry.Name))
		target := filepath.Join(temporary, clean)
		if clean == "." || strings.HasPrefix(clean, ".."+string(os.PathSeparator)) || filepath.Dir(target) == componentDir || !strings.HasPrefix(target, temporary+string(os.PathSeparator)) {
			return fmt.Errorf("unsafe archive path")
		}
		if entry.FileInfo().IsDir() {
			if err := os.MkdirAll(target, 0o755); err != nil {
				return err
			}
			continue
		}
		if entry.Mode()&os.ModeSymlink != 0 || entry.UncompressedSize64 > maxExpandedArchiveBytes {
			return fmt.Errorf("unsafe archive entry")
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		source, err := entry.Open()
		if err != nil {
			return err
		}
		destination, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
		if err == nil {
			_, err = io.Copy(destination, io.LimitReader(source, int64(entry.UncompressedSize64)+1))
		}
		_ = source.Close()
		if destination != nil {
			_ = destination.Close()
		}
		if err != nil {
			return err
		}
	}
	manifest, err := json.Marshal(archive.Metadata)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(temporary, ".kafkamenu-component.json"), manifest, 0o644); err != nil {
		return err
	}
	destination := filepath.Join(componentDir, "kafkamenu-"+archive.Metadata.Owner+"-"+archive.Metadata.Name)
	backup := destination + ".previous"
	_ = os.RemoveAll(backup)
	if _, err := os.Stat(destination); err == nil {
		if err := os.Rename(destination, backup); err != nil {
			return err
		}
	}
	if err := os.Rename(temporary, destination); err != nil {
		_ = os.Rename(backup, destination)
		return err
	}
	_ = os.RemoveAll(backup)
	return nil
}

func randomStageID() (string, error) {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(value[:]), nil
}

func cleanupStagedArchives() {
	entries, err := os.ReadDir(stagingDir)
	if err != nil {
		return
	}
	cutoff := time.Now().Add(-30 * time.Minute)
	for _, entry := range entries {
		if entry.Type().IsRegular() && strings.HasSuffix(entry.Name(), ".zip") {
			if info, err := entry.Info(); err == nil && info.ModTime().Before(cutoff) {
				_ = os.Remove(filepath.Join(stagingDir, entry.Name()))
			}
		}
	}
}
