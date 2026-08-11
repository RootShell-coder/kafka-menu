package main

import (
	"fmt"
	"os"
	"path/filepath"
)

func replaceRootVerifierFile(path, hash string) error {
	directory := filepath.Dir(path)
	temporary, err := os.CreateTemp(directory, ".root-verifier-*")
	if err != nil {
		return fmt.Errorf("create temporary verifier: %w", err)
	}
	temporaryPath := temporary.Name()
	committed := false
	defer func() {
		_ = temporary.Close()
		if !committed {
			_ = os.Remove(temporaryPath)
		}
	}()
	if err := temporary.Chmod(0o600); err != nil {
		return fmt.Errorf("restrict verifier permissions: %w", err)
	}
	if _, err := temporary.WriteString(hash + "\n"); err != nil {
		return fmt.Errorf("write verifier: %w", err)
	}
	if err := temporary.Sync(); err != nil {
		return fmt.Errorf("sync verifier: %w", err)
	}
	if err := temporary.Close(); err != nil {
		return fmt.Errorf("close verifier: %w", err)
	}
	if err := os.Rename(temporaryPath, path); err != nil {
		return fmt.Errorf("replace verifier: %w", err)
	}
	committed = true
	return nil
}
