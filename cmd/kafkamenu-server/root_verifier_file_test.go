package main

import (
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/crypto/bcrypt"
)

func TestLoadRootSessionsFromRotatableBcryptFile(t *testing.T) {
	clearServerConfigEnv(t)
	hash, err := bcrypt.GenerateFromPassword([]byte("old-password"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "root.bcrypt")
	if err := os.WriteFile(path, append(hash, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("ROOT_PASSWORD_BCRYPT_FILE", path)
	manager, err := loadRootSessions()
	if err != nil {
		t.Fatal(err)
	}
	if !manager.Available() || !manager.RotationAvailable() {
		t.Fatal("rotatable root verifier was not enabled")
	}
	if rotated, err := manager.RotatePassword("old-password", "new-password-123"); err != nil || !rotated {
		t.Fatalf("rotation: rotated=%v err=%v", rotated, err)
	}
	stored, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if bcrypt.CompareHashAndPassword(stored, []byte("new-password-123")) != nil {
		t.Fatal("new bcrypt verifier was not persisted")
	}
}
