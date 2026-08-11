package identity

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestRootPasswordRotationPersistsHashAndInvalidatesSessions(t *testing.T) {
	verifier, err := NewRootPasswordVerifierFromPassword("old-password")
	if err != nil {
		t.Fatal(err)
	}
	var persisted string
	manager, err := NewRootSessionManager(RootSessionOptions{
		Verifier: verifier,
		Secret:   []byte("root-rotation-test-secret-at-least-32-bytes"),
		TTL:      time.Hour,
		PersistVerifier: func(hash string) error {
			persisted = hash
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, cookie, ok, err := manager.Login("old-password")
	if err != nil || !ok {
		t.Fatalf("initial login: ok=%v err=%v", ok, err)
	}
	rotated, err := manager.RotatePassword("old-password", "new-password")
	if err != nil || !rotated {
		t.Fatalf("rotation: rotated=%v err=%v", rotated, err)
	}
	if !strings.HasPrefix(persisted, "$2") || strings.Contains(persisted, "new-password") {
		t.Fatalf("persisted value is not a redacted bcrypt verifier")
	}
	if _, found := manager.Session(cookie); found {
		t.Fatal("pre-rotation session remained valid")
	}
	if _, _, ok, _ := manager.Login("old-password"); ok {
		t.Fatal("old password remained valid")
	}
	if _, _, ok, err := manager.Login("new-password"); err != nil || !ok {
		t.Fatalf("new password login: ok=%v err=%v", ok, err)
	}
}

func TestRootPasswordRotationDoesNotChangeVerifierWhenPersistenceFails(t *testing.T) {
	verifier, _ := NewRootPasswordVerifierFromPassword("old-password")
	manager, _ := NewRootSessionManager(RootSessionOptions{
		Verifier:        verifier,
		PersistVerifier: func(string) error { return errors.New("disk full") },
	})
	if rotated, err := manager.RotatePassword("old-password", "new-password"); rotated || err == nil {
		t.Fatalf("rotation unexpectedly succeeded: rotated=%v err=%v", rotated, err)
	}
	if _, _, ok, err := manager.Login("old-password"); err != nil || !ok {
		t.Fatalf("old verifier was not retained: ok=%v err=%v", ok, err)
	}
}

func TestRootPasswordRotationCannotBeOvertakenByOldPasswordLogin(t *testing.T) {
	verifier, _ := NewRootPasswordVerifierFromPassword("old-password")
	persisting := make(chan struct{})
	release := make(chan struct{})
	manager, _ := NewRootSessionManager(RootSessionOptions{
		Verifier: verifier,
		PersistVerifier: func(string) error {
			close(persisting)
			<-release
			return nil
		},
	})
	rotationDone := make(chan error, 1)
	go func() {
		_, err := manager.RotatePassword("old-password", "new-password-123")
		rotationDone <- err
	}()
	<-persisting
	loginDone := make(chan bool, 1)
	go func() {
		_, _, ok, _ := manager.Login("old-password")
		loginDone <- ok
	}()
	close(release)
	if err := <-rotationDone; err != nil {
		t.Fatal(err)
	}
	if <-loginDone {
		t.Fatal("old-password login overtook rotation")
	}
}
