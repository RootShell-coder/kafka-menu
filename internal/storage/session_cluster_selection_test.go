package storage

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestSessionClusterSelectionsAreIndependent(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	defer store.Close()

	first, second := sessionClusterTestClusters()
	upsertSessionClusterTestClusters(t, ctx, store, first, second)
	if err := store.SelectSessionClusterWithAudit(ctx, "session-a", first.ID, sessionClusterAuditEvent(first)); err != nil {
		t.Fatalf("select first session cluster: %v", err)
	}
	if err := store.SelectSessionClusterWithAudit(ctx, "session-b", second.ID, sessionClusterAuditEvent(second)); err != nil {
		t.Fatalf("select second session cluster: %v", err)
	}
	selectedA, err := store.GetSessionCluster(ctx, "session-a", second.ID)
	if err != nil {
		t.Fatalf("get first session cluster: %v", err)
	}
	selectedB, err := store.GetSessionCluster(ctx, "session-b", first.ID)
	if err != nil {
		t.Fatalf("get second session cluster: %v", err)
	}
	if selectedA.ID != first.ID || selectedB.ID != second.ID {
		t.Fatalf("session selections leaked: A=%q B=%q", selectedA.ID, selectedB.ID)
	}
}

func TestSessionClusterSelectionRollsBackWithAudit(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	defer store.Close()
	first, second := sessionClusterTestClusters()
	upsertSessionClusterTestClusters(t, ctx, store, first, second)
	if err := store.SelectSessionClusterWithAudit(ctx, "session-a", first.ID, sessionClusterAuditEvent(first)); err != nil {
		t.Fatalf("select initial cluster: %v", err)
	}
	if err := store.SelectSessionClusterWithAudit(ctx, "session-a", second.ID, AuditEvent{}); err == nil {
		t.Fatal("expected invalid audit event to fail")
	}
	selected, err := store.GetSessionCluster(ctx, "session-a", second.ID)
	if err != nil || selected.ID != first.ID {
		t.Fatalf("failed selection changed session: cluster=%#v err=%v", selected, err)
	}
}

func TestConcurrentSessionSelectionsDoNotConflict(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	defer store.Close()
	first, second := sessionClusterTestClusters()
	upsertSessionClusterTestClusters(t, ctx, store, first, second)

	start := make(chan struct{})
	errs := make(chan error, 2)
	var wait sync.WaitGroup
	for sessionID, cluster := range map[string]Cluster{"session-a": first, "session-b": second} {
		sessionID, cluster := sessionID, cluster
		wait.Add(1)
		go func() {
			defer wait.Done()
			<-start
			errs <- store.SelectSessionClusterWithAudit(ctx, sessionID, cluster.ID, sessionClusterAuditEvent(cluster))
		}()
	}
	close(start)
	wait.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent session selection failed: %v", err)
		}
	}
}

func TestSessionSelectionFallsBackAfterClearOrDelete(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	defer store.Close()
	first, second := sessionClusterTestClusters()
	upsertSessionClusterTestClusters(t, ctx, store, first, second)
	if err := store.SelectSessionClusterWithAudit(ctx, "session-a", first.ID, sessionClusterAuditEvent(first)); err != nil {
		t.Fatalf("select cluster: %v", err)
	}
	if err := store.DeleteCluster(ctx, first.ID); err != nil {
		t.Fatalf("delete selected cluster: %v", err)
	}
	fallback, err := store.GetSessionCluster(ctx, "session-a", second.ID)
	if err != nil || fallback.ID != second.ID {
		t.Fatalf("deleted selection fallback=%#v err=%v", fallback, err)
	}
}

func TestSessionDefaultDoesNotChangeWhenEarlierNamedClusterIsAdded(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	defer store.Close()

	first := Cluster{ID: "session-default-zulu", Name: "Zulu", BootstrapServers: "zulu:9092", KafkaVersion: "4.0.0", Enabled: true}
	if err := store.UpsertCluster(ctx, first); err != nil {
		t.Fatalf("upsert initial fallback cluster: %v", err)
	}
	selected, err := store.GetSessionCluster(ctx, "session-without-selection", "missing-configured-cluster")
	if err != nil || selected.ID != first.ID {
		t.Fatalf("initial fallback=%#v err=%v", selected, err)
	}

	time.Sleep(time.Millisecond)
	earlierNamed := Cluster{ID: "session-default-alpha", Name: "Alpha", BootstrapServers: "alpha:9092", KafkaVersion: "4.0.0", Enabled: true}
	if err := store.UpsertCluster(ctx, earlierNamed); err != nil {
		t.Fatalf("upsert earlier-named cluster: %v", err)
	}
	selected, err = store.GetSessionCluster(ctx, "session-without-selection", "missing-configured-cluster")
	if err != nil || selected.ID != first.ID {
		t.Fatalf("fallback changed after adding cluster: cluster=%#v err=%v", selected, err)
	}
}

func sessionClusterTestClusters() (Cluster, Cluster) {
	return Cluster{ID: "session-test-first", Name: "Session Test First", BootstrapServers: "first:9092", KafkaVersion: "4.0.0", Enabled: true},
		Cluster{ID: "session-test-second", Name: "Session Test Second", BootstrapServers: "second:9092", KafkaVersion: "4.0.0", Enabled: true}
}

func upsertSessionClusterTestClusters(t *testing.T, ctx context.Context, store *Store, clusters ...Cluster) {
	t.Helper()
	for _, cluster := range clusters {
		if err := store.UpsertCluster(ctx, cluster); err != nil {
			t.Fatalf("upsert cluster %q: %v", cluster.ID, err)
		}
	}
}

func sessionClusterAuditEvent(cluster Cluster) AuditEvent {
	return AuditEvent{
		Timestamp: time.Now().UTC(), Operation: "cluster.select", ClusterID: cluster.ID,
		ClusterName: cluster.Name, TargetType: "cluster", TargetName: cluster.ID,
		Success: true, RequestJSON: fmt.Sprintf(`{"id":%q}`, cluster.ID),
	}
}
