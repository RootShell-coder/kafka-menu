package main

import (
	"archive/zip"
	"os"
	"path/filepath"
	"testing"
)

func TestInspectPluginArchiveAcceptsGenericVendorZIPWithJAR(t *testing.T) {
	path := writeTestZIP(t, map[string]string{"vendor/lib/custom-connector.jar": "jar bytes", "vendor/README.txt": "docs"})
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := inspectPluginArchive(path, info.Size())
	if err != nil || manifest != nil {
		t.Fatalf("manifest=%+v err=%v", manifest, err)
	}
}

func TestInspectPluginArchiveRejectsTraversalAndMissingJAR(t *testing.T) {
	for name, files := range map[string]map[string]string{
		"traversal":   {"../escape.jar": "jar"},
		"missing jar": {"plugin/readme.txt": "text"},
	} {
		t.Run(name, func(t *testing.T) {
			path := writeTestZIP(t, files)
			info, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := inspectPluginArchive(path, info.Size()); err == nil {
				t.Fatal("unsafe plugin archive was accepted")
			}
		})
	}
}

func TestInspectPluginArchiveReadsOptionalConfluentManifest(t *testing.T) {
	path := writeTestZIP(t, map[string]string{
		"plugin/lib/connector.jar": "jar",
		"plugin/manifest.json":     `{"name":"jdbc","version":"2.0.0","owner":{"username":"acme"}}`,
	})
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := inspectPluginArchive(path, info.Size())
	if err != nil || manifest == nil || manifest.Owner != "acme" || manifest.Name != "jdbc" || manifest.Version != "2.0.0" {
		t.Fatalf("manifest=%+v err=%v", manifest, err)
	}
}

func writeTestZIP(t *testing.T, files map[string]string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "plugin.zip")
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	writer := zip.NewWriter(file)
	for name, content := range files {
		entry, err := writer.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := entry.Write([]byte(content)); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}
