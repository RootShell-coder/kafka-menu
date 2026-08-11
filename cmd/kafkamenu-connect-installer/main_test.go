package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestVerifiedComponentPathRequiresExactManifest(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "acme-jdbc")
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	manifest := []byte(`{"name":"jdbc","version":"2.0.0","owner":{"username":"acme"}}`)
	if err := os.WriteFile(filepath.Join(path, "manifest.json"), manifest, 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := verifiedComponentPathAt(root, "acme/jdbc:2.0.0"); err != nil || got != path {
		t.Fatalf("path=%q err=%v", got, err)
	}
	if _, err := verifiedComponentPathAt(root, "acme/jdbc:3.0.0"); err == nil {
		t.Fatal("mismatched manifest version was accepted")
	}
}

func TestVerifiedComponentPathRejectsSymlink(t *testing.T) {
	root := t.TempDir()
	target := t.TempDir()
	if err := os.Symlink(target, filepath.Join(root, "acme-jdbc")); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	if _, err := verifiedComponentPathAt(root, "acme/jdbc:2.0.0"); err == nil {
		t.Fatal("symlink component path was accepted")
	}
}
