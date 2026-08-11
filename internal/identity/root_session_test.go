package identity

import (
	"testing"
	"time"
)

func TestRootSessionManagerBoundsActiveSessions(t *testing.T) {
	verifier, err := NewRootPasswordVerifierFromPassword("secret")
	if err != nil {
		t.Fatalf("create verifier: %v", err)
	}
	manager, err := NewRootSessionManager(RootSessionOptions{
		Verifier: verifier, Secret: []byte("test-secret"), MaxSessions: 1, TTL: time.Hour,
	})
	if err != nil {
		t.Fatalf("create manager: %v", err)
	}
	if _, _, ok, err := manager.Login("secret"); err != nil || !ok {
		t.Fatalf("first login failed: ok=%v err=%v", ok, err)
	}
	if _, _, _, err := manager.Login("secret"); err == nil {
		t.Fatal("second active root session exceeded configured capacity")
	}
}

func TestRootSessionManagerReportsExpiredSessionsOnce(t *testing.T) {
	now := time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC)
	verifier, err := NewRootPasswordVerifierFromPassword("secret")
	if err != nil {
		t.Fatalf("create verifier: %v", err)
	}
	manager, err := NewRootSessionManager(RootSessionOptions{
		Verifier: verifier, Secret: []byte("test-secret"), TTL: time.Hour,
		Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("create manager: %v", err)
	}
	session, signedID, ok, err := manager.Login("secret")
	if err != nil || !ok {
		t.Fatalf("login failed: ok=%v err=%v", ok, err)
	}
	now = session.ExpiresAt.Add(time.Second)
	if _, ok := manager.Session(signedID); ok {
		t.Fatal("expired session was accepted")
	}
	expired := manager.PruneExpiredSessions()
	if len(expired) != 1 || expired[0].AuditID != session.AuditID || expired[0].Principal != session.Principal {
		t.Fatalf("expired sessions = %#v", expired)
	}
	if again := manager.PruneExpiredSessions(); len(again) != 0 {
		t.Fatalf("expired session reported twice: %#v", again)
	}
}
