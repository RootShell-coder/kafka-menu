package kafka

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

var (
	ErrSchedulerQueueFull    = errors.New("Kafka operation queue is full")
	ErrSchedulerQueueExpired = errors.New("Kafka operation expired while queued")
	ErrSchedulerClosed       = errors.New("Kafka operation scheduler is closed")
)

type SchedulerOptions struct {
	MaxConcurrent int
	MaxQueueDepth int
	MaxQueueAge   time.Duration
	StartInterval time.Duration
}

func DefaultSchedulerOptions() SchedulerOptions {
	return SchedulerOptions{MaxConcurrent: 8, MaxQueueDepth: 256, MaxQueueAge: 30 * time.Second, StartInterval: 25 * time.Millisecond}
}

func (o SchedulerOptions) Validate() error {
	if o.MaxConcurrent < 1 {
		return fmt.Errorf("Kafka scheduler max concurrency must be greater than zero")
	}
	if o.MaxQueueDepth < 1 {
		return fmt.Errorf("Kafka scheduler queue depth must be greater than zero")
	}
	if o.MaxQueueAge <= 0 {
		return fmt.Errorf("Kafka scheduler queue age must be greater than zero")
	}
	if o.StartInterval < 0 {
		return fmt.Errorf("Kafka scheduler start interval must not be negative")
	}
	return nil
}

type SchedulerSnapshot struct {
	Active         int
	Queued         int
	OldestQueueAge time.Duration
	Enqueued       uint64
	Started        uint64
	Completed      uint64
	Rejected       uint64
	Expired        uint64
	Canceled       uint64
}

type clusterScheduler struct {
	mu       sync.Mutex
	options  SchedulerOptions
	clusters map[string]*clusterSchedule
	closed   bool
	now      func() time.Time
}

type clusterSchedule struct {
	active    int
	queue     []*scheduleWaiter
	nextStart time.Time
	timer     *time.Timer
	enqueued  uint64
	started   uint64
	completed uint64
	rejected  uint64
	expired   uint64
	canceled  uint64
}

type scheduleWaiter struct {
	enqueued time.Time
	result   chan error
	granted  bool
	released bool
}

func newClusterScheduler(options SchedulerOptions) *clusterScheduler {
	if err := options.Validate(); err != nil {
		options = DefaultSchedulerOptions()
	}
	return &clusterScheduler{options: options, clusters: map[string]*clusterSchedule{}, now: time.Now}
}

func (s *clusterScheduler) acquire(ctx context.Context, key string) (func(), error) {
	if s == nil {
		return func() {}, nil
	}
	waiter := &scheduleWaiter{enqueued: s.now(), result: make(chan error, 1)}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, ErrSchedulerClosed
	}
	cluster := s.clusters[key]
	if cluster == nil {
		cluster = &clusterSchedule{}
		s.clusters[key] = cluster
	}
	if len(cluster.queue) >= s.options.MaxQueueDepth {
		cluster.rejected++
		s.mu.Unlock()
		return nil, ErrSchedulerQueueFull
	}
	cluster.queue = append(cluster.queue, waiter)
	cluster.enqueued++
	s.dispatchLocked(key, cluster)
	s.mu.Unlock()

	select {
	case err := <-waiter.result:
		if err != nil {
			return nil, err
		}
		var once sync.Once
		return func() { once.Do(func() { s.release(key, waiter) }) }, nil
	case <-ctx.Done():
		s.cancel(key, waiter)
		return nil, ctx.Err()
	}
}

func (s *clusterScheduler) cancel(key string, waiter *scheduleWaiter) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cluster := s.clusters[key]
	if cluster == nil {
		return
	}
	if waiter.granted {
		s.releaseLocked(key, cluster, waiter)
		return
	}
	for i, queued := range cluster.queue {
		if queued == waiter {
			cluster.queue = append(cluster.queue[:i], cluster.queue[i+1:]...)
			cluster.canceled++
			break
		}
	}
	s.dispatchLocked(key, cluster)
}

func (s *clusterScheduler) release(key string, waiter *scheduleWaiter) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cluster := s.clusters[key]
	if cluster == nil {
		return
	}
	s.releaseLocked(key, cluster, waiter)
}

func (s *clusterScheduler) releaseLocked(key string, cluster *clusterSchedule, waiter *scheduleWaiter) {
	if waiter.released {
		return
	}
	waiter.released = true
	if waiter.granted && cluster.active > 0 {
		cluster.active--
		cluster.completed++
	}
	s.dispatchLocked(key, cluster)
}

func (s *clusterScheduler) dispatchLocked(key string, cluster *clusterSchedule) {
	if s.closed {
		return
	}
	now := s.now()
	for len(cluster.queue) > 0 && now.Sub(cluster.queue[0].enqueued) >= s.options.MaxQueueAge {
		waiter := cluster.queue[0]
		cluster.queue = cluster.queue[1:]
		cluster.expired++
		waiter.result <- ErrSchedulerQueueExpired
	}
	if cluster.active >= s.options.MaxConcurrent || len(cluster.queue) == 0 {
		s.scheduleWakeLocked(key, cluster, now)
		return
	}
	if now.Before(cluster.nextStart) {
		s.scheduleWakeLocked(key, cluster, now)
		return
	}
	waiter := cluster.queue[0]
	cluster.queue = cluster.queue[1:]
	waiter.granted = true
	cluster.active++
	cluster.started++
	cluster.nextStart = now.Add(s.options.StartInterval)
	waiter.result <- nil
	s.scheduleWakeLocked(key, cluster, now)
}

func (s *clusterScheduler) scheduleWakeLocked(key string, cluster *clusterSchedule, now time.Time) {
	if cluster.timer != nil {
		cluster.timer.Stop()
		cluster.timer = nil
	}
	if len(cluster.queue) == 0 {
		return
	}
	wake := cluster.queue[0].enqueued.Add(s.options.MaxQueueAge)
	if cluster.active < s.options.MaxConcurrent && cluster.nextStart.Before(wake) {
		wake = cluster.nextStart
	}
	delay := wake.Sub(now)
	if delay < 0 {
		delay = 0
	}
	cluster.timer = time.AfterFunc(delay, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		current := s.clusters[key]
		if current == cluster {
			cluster.timer = nil
			s.dispatchLocked(key, cluster)
		}
	})
}

func (s *clusterScheduler) Snapshot(key string) SchedulerSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	cluster := s.clusters[key]
	if cluster == nil {
		return SchedulerSnapshot{}
	}
	snapshot := SchedulerSnapshot{Active: cluster.active, Queued: len(cluster.queue), Enqueued: cluster.enqueued, Started: cluster.started, Completed: cluster.completed, Rejected: cluster.rejected, Expired: cluster.expired, Canceled: cluster.canceled}
	if len(cluster.queue) > 0 {
		snapshot.OldestQueueAge = s.now().Sub(cluster.queue[0].enqueued)
	}
	return snapshot
}

func (s *clusterScheduler) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.closed = true
	for _, cluster := range s.clusters {
		if cluster.timer != nil {
			cluster.timer.Stop()
		}
		for _, waiter := range cluster.queue {
			waiter.result <- ErrSchedulerClosed
		}
		cluster.queue = nil
	}
}

type adminExecutionResult[T any] struct {
	value T
	err   error
}

func executeAdmin[T any](ctx context.Context, service Service, cfg ClusterConfig, call func(AdminClient) (T, error)) (T, error) {
	return executeAdminWithFactory(ctx, service, cfg, service.factory.NewAdmin, call)
}
func executeAdminWithFactory[T any](ctx context.Context, service Service, cfg ClusterConfig, open func(ClusterConfig) (AdminClient, error), call func(AdminClient) (T, error)) (T, error) {
	return executeBounded(ctx, service, cfg, func() (T, error) {
		admin, err := open(cfg)
		if err != nil {
			var zero T
			return zero, fmt.Errorf("create Kafka admin client: %w", err)
		}
		defer admin.Close()
		return call(admin)
	})
}
func executeBounded[T any](ctx context.Context, service Service, cfg ClusterConfig, call func() (T, error)) (T, error) {
	return executeBoundedContext(ctx, service, cfg, func(context.Context) (T, error) { return call() })
}
func executeBoundedContext[T any](ctx context.Context, service Service, cfg ClusterConfig, call func(context.Context) (T, error)) (T, error) {
	var zero T
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	release, err := service.scheduler.acquire(ctx, schedulerClusterKey(cfg))
	if err != nil {
		return zero, err
	}
	done := make(chan adminExecutionResult[T], 1)
	go func() {
		defer release()
		defer func() {
			if recovered := recover(); recovered != nil {
				done <- adminExecutionResult[T]{err: fmt.Errorf("Kafka admin operation panicked: %v", recovered)}
			}
		}()
		value, err := call(ctx)
		done <- adminExecutionResult[T]{value: value, err: err}
	}()
	select {
	case <-ctx.Done():
		return zero, ctx.Err()
	case result := <-done:
		return result.value, result.err
	}
}
func executeAdminCommand(ctx context.Context, service Service, cfg ClusterConfig, call func(AdminClient) error) error {
	_, err := executeAdmin(ctx, service, cfg, func(admin AdminClient) (struct{}, error) { return struct{}{}, call(admin) })
	return err
}
func schedulerClusterKey(cfg ClusterConfig) string {
	if id := strings.TrimSpace(cfg.ID); id != "" {
		return id
	}
	return strings.Join(cfg.BootstrapServers, ",")
}
