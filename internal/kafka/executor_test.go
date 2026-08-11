package kafka

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestExecuteAdminLimitsConcurrencyUntilTimedOutCallFinishes(t *testing.T) {
	admin := &fakeAdmin{}
	service := NewService(fakeFactory{admin: admin})
	service.scheduler = newClusterScheduler(SchedulerOptions{MaxConcurrent: 1, MaxQueueDepth: 10, MaxQueueAge: time.Second, StartInterval: 0})
	cfg := ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: 20 * time.Millisecond}
	started := make(chan struct{})
	release := make(chan struct{})
	firstDone := make(chan error, 1)
	go func() {
		firstDone <- executeAdminCommand(context.Background(), service, cfg, func(AdminClient) error {
			close(started)
			<-release
			return nil
		})
	}()
	<-started

	var secondCalled atomic.Bool
	err := executeAdminCommand(context.Background(), service, cfg, func(AdminClient) error {
		secondCalled.Store(true)
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "deadline exceeded") {
		t.Fatalf("second call error = %v", err)
	}
	if secondCalled.Load() {
		t.Fatal("second call passed the per-cluster concurrency limit")
	}
	close(release)
	<-firstDone
}

func TestClusterSchedulerQueuesFIFOAndPacesStarts(t *testing.T) {
	scheduler := newClusterScheduler(SchedulerOptions{MaxConcurrent: 2, MaxQueueDepth: 10, MaxQueueAge: time.Second, StartInterval: 30 * time.Millisecond})
	defer scheduler.Close()
	type grant struct {
		index   int
		at      time.Time
		release func()
	}
	grants := make(chan grant, 3)
	for index := 0; index < 3; index++ {
		go func(index int) {
			release, err := scheduler.acquire(context.Background(), "local")
			if err != nil {
				t.Errorf("acquire %d: %v", index, err)
				return
			}
			grants <- grant{index: index, at: time.Now(), release: release}
		}(index)
		time.Sleep(time.Millisecond)
	}
	first := <-grants
	second := <-grants
	if first.index != 0 || second.index != 1 {
		t.Fatalf("grant order = %d,%d", first.index, second.index)
	}
	if second.at.Sub(first.at) < 20*time.Millisecond {
		t.Fatalf("starts were not paced: %v", second.at.Sub(first.at))
	}
	first.release()
	third := <-grants
	if third.index != 2 {
		t.Fatalf("third grant index = %d", third.index)
	}
	second.release()
	third.release()
	snapshot := scheduler.Snapshot("local")
	if snapshot.Enqueued != 3 || snapshot.Started != 3 || snapshot.Completed != 3 {
		t.Fatalf("scheduler metrics = %#v", snapshot)
	}
}

func TestClusterSchedulerRejectsQueueOverflow(t *testing.T) {
	scheduler := newClusterScheduler(SchedulerOptions{MaxConcurrent: 1, MaxQueueDepth: 1, MaxQueueAge: time.Second, StartInterval: 0})
	defer scheduler.Close()
	release, err := scheduler.acquire(context.Background(), "local")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	waiting := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _, err := scheduler.acquire(ctx, "local"); waiting <- err }()
	for scheduler.Snapshot("local").Queued != 1 {
		time.Sleep(time.Millisecond)
	}
	if _, err := scheduler.acquire(context.Background(), "local"); !errors.Is(err, ErrSchedulerQueueFull) {
		t.Fatalf("overflow error = %v", err)
	}
	if scheduler.Snapshot("local").Rejected != 1 {
		t.Fatalf("scheduler metrics = %#v", scheduler.Snapshot("local"))
	}
	cancel()
	<-waiting
}

func TestClusterSchedulerExpiresQueuedCall(t *testing.T) {
	scheduler := newClusterScheduler(SchedulerOptions{MaxConcurrent: 1, MaxQueueDepth: 2, MaxQueueAge: 25 * time.Millisecond, StartInterval: 0})
	defer scheduler.Close()
	release, err := scheduler.acquire(context.Background(), "local")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	_, err = scheduler.acquire(context.Background(), "local")
	if !errors.Is(err, ErrSchedulerQueueExpired) {
		t.Fatalf("expiry error = %v", err)
	}
	if scheduler.Snapshot("local").Expired != 1 {
		t.Fatalf("scheduler metrics = %#v", scheduler.Snapshot("local"))
	}
}

func TestClusterSchedulerCloseUnblocksQueue(t *testing.T) {
	scheduler := newClusterScheduler(SchedulerOptions{MaxConcurrent: 1, MaxQueueDepth: 2, MaxQueueAge: time.Second, StartInterval: 0})
	release, err := scheduler.acquire(context.Background(), "local")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	done := make(chan error, 1)
	go func() { _, err := scheduler.acquire(context.Background(), "local"); done <- err }()
	for scheduler.Snapshot("local").Queued != 1 {
		time.Sleep(time.Millisecond)
	}
	scheduler.Close()
	if err := <-done; !errors.Is(err, ErrSchedulerClosed) {
		t.Fatalf("close error = %v", err)
	}
}

func TestExecuteAdminRecoversPanicAndClosesClient(t *testing.T) {
	admin := &fakeAdmin{}
	service := NewService(fakeFactory{admin: admin})
	cfg := ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second}

	err := executeAdminCommand(context.Background(), service, cfg, func(AdminClient) error {
		panic("broken adapter")
	})
	if err == nil || !strings.Contains(err.Error(), "panicked") {
		t.Fatalf("panic error = %v", err)
	}
	if !admin.closed {
		t.Fatal("admin client was not closed after panic")
	}
}
