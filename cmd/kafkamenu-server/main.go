package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/brokermonitor"
	"github.com/RootShell-coder/kafka-menu/internal/connectinstaller"
	"github.com/RootShell-coder/kafka-menu/internal/httpapi"
	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/kafkaconnect"
	"github.com/RootShell-coder/kafka-menu/internal/ksqldb"
	"github.com/RootShell-coder/kafka-menu/internal/operations"
	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

var version = "dev"

func main() {
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		os.Exit(runHealthcheck())
	}

	cfg, err := loadServerConfig()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	logger := newLogger(cfg.LogLevel)
	cfg.Logger = logger
	startupCtx, startupCancel := context.WithTimeout(context.Background(), cfg.RequestLimit)
	deps, err := openServerDependencies(startupCtx, cfg)
	startupCancel()
	if err != nil {
		logger.Error("server dependencies failed", "error", err)
		os.Exit(1)
	}
	defer func() {
		if err := deps.Close(); err != nil {
			logger.Error("server dependencies close failed", "error", err)
		}
	}()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	watchers := httpapi.NewSessionWatcherRegistry()
	providers := make([]expiredSessionProvider, 0, 2)
	if cfg.RootSessions != nil {
		providers = append(providers, cfg.RootSessions)
	}
	if deps.oidc != nil {
		providers = append(providers, deps.oidc)
	}
	go runSessionCleanup(ctx, cfg.RequestLimit, logger, deps.store, watchers, providers...)

	handler := newRuntimeHandler(ctx, cfg, deps, watchers)
	if closer, ok := handler.(interface{ Close() }); ok {
		defer closer.Close()
	}
	server := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
	}

	errc := make(chan error, 1)
	go func() {
		logger.Info("starting Kafka Menu server", "addr", cfg.HTTPAddr, "version", cfg.Version)
		errc <- server.ListenAndServe()
	}()

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			logger.Error("server shutdown failed", "error", err)
			os.Exit(1)
		}
		logger.Info("server stopped")
	case err := <-errc:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("server failed", "error", err)
			os.Exit(1)
		}
	}
}

func newHandler(cfg serverConfig, deps serverDependencies) http.Handler {
	return newHandlerWithWatchers(cfg, deps, httpapi.NewSessionWatcherRegistry())
}

func newHandlerWithWatchers(cfg serverConfig, deps serverDependencies, watchers *httpapi.SessionWatcherRegistry) http.Handler {
	return buildHandler(context.Background(), cfg, deps, watchers, false)
}

func newRuntimeHandler(ctx context.Context, cfg serverConfig, deps serverDependencies, watchers *httpapi.SessionWatcherRegistry) http.Handler {
	return buildHandler(ctx, cfg, deps, watchers, true)
}

func buildHandler(parent context.Context, cfg serverConfig, deps serverDependencies, watchers *httpapi.SessionWatcherRegistry, runBrokerMonitor bool) http.Handler {
	mux := http.NewServeMux()
	kafkaService, err := kafka.NewServiceWithOptions(kafka.SaramaAdminFactory{
		Secrets:  deps.kafkaSecrets,
		TLS:      deps.certificates,
		Kerberos: deps.kerberos,
	}, cfg.KafkaScheduler)
	if err != nil {
		panic(fmt.Errorf("configure Kafka scheduler: %w", err))
	}
	schemaService := schemaregistry.NewService()
	ksqlService := ksqldb.NewService()
	connectService := kafkaconnect.NewService()
	connectInstaller := connectinstaller.NewClient(cfg.KafkaConnectInstallerToken)
	var stopBrokerMonitor context.CancelFunc
	var brokerMonitorDone <-chan struct{}
	var brokerMonitor *brokermonitor.Monitor
	if runBrokerMonitor && deps.store != nil {
		monitorCtx, cancel := context.WithCancel(parent)
		done := make(chan struct{})
		brokerMonitor = brokermonitor.New(brokermonitor.Options{Store: deps.store, Kafka: kafkaService, Logger: cfg.Logger})
		go func() {
			defer close(done)
			brokerMonitor.Run(monitorCtx)
		}()
		stopBrokerMonitor = cancel
		brokerMonitorDone = done
	}
	var reassignmentManager *operations.ReassignmentManager
	if deps.store != nil {
		reassignmentManager, err = operations.NewReassignmentManager(operations.ReassignmentManagerOptions{
			Operations: deps.store, Clusters: deps.store, Kafka: kafkaService, Audit: deps.store,
			KafkaTimeout: cfg.RequestLimit, Logger: cfg.Logger,
		})
		if err != nil {
			kafkaService.Close()
			panic(fmt.Errorf("configure durable reassignment operations: %w", err))
		}
	}
	httpapi.New(httpapi.Options{
		Version:                cfg.Version,
		Kafka:                  kafkaService,
		Cluster:                cfg.KafkaCluster,
		Clusters:               deps.store,
		BrokerRefresh:          brokerMonitor,
		SessionClusters:        deps.store,
		Audit:                  deps.store,
		Access:                 deps.store,
		Settings:               deps.store,
		CertificateMaterials:   deps.store,
		CertificateMutations:   newCertificateManager(deps.certificates, deps.store, kafkaService, cfg.RequestLimit),
		TLSMaterials:           deps.certificates,
		KerberosMaterials:      deps.store,
		KerberosMutations:      newKerberosManager(deps.kerberos, deps.store, kafkaService, cfg.RequestLimit),
		SchemaRegistry:         schemaService,
		SchemaRegistryURL:      cfg.SchemaURL,
		KSQLDB:                 ksqlService,
		KSQLDBURL:              cfg.KSQLDBURL,
		KafkaConnect:           connectService,
		KafkaConnectURL:        cfg.KafkaConnectURL,
		ConnectPluginInstaller: connectInstaller,
		RootSessions:           cfg.RootSessions,
		OIDCSessions:           deps.oidc,
		RequireAuthentication:  cfg.AuthMode == "required",
		RequestLimit:           cfg.RequestLimit,
		Watchers:               watchers,
		Operations:             deps.store,
		ReassignmentOperations: reassignmentManager,
	}).Register(mux)
	mux.HandleFunc("/api/", apiNotFoundHandler)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if !allowReadMethod(w, r) {
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/readyz", readinessHandler(configureReadiness(cfg, deps, kafkaService, schemaService, ksqlService)))
	mux.Handle("/", spaFileServer(cfg.StaticAssets.fileSystem()))

	var handler http.Handler = mux
	handler = panicRecoveryMiddleware(handler, cfg.Logger)
	handler = requestTimeoutMiddleware(handler, cfg.RequestLimit)
	handler = requestBodyLimitMiddleware(handler, maxAPIRequestBodyBytes)
	handler = requestLoggingMiddleware(handler, cfg.Logger)
	handler = requestIDMiddleware(handler)
	handler = trustedProxyMiddleware(handler, cfg.TrustedProxy)
	return &closableHTTPHandler{Handler: handler, close: func() {
		if stopBrokerMonitor != nil {
			stopBrokerMonitor()
			select {
			case <-brokerMonitorDone:
			case <-time.After(5 * time.Second):
				cfg.Logger.Warn("broker monitor shutdown timed out")
			}
		}
		if reassignmentManager != nil {
			reassignmentManager.Close()
		}
		kafkaService.Close()
	}}
}

type closableHTTPHandler struct {
	http.Handler
	close func()
}

func (h *closableHTTPHandler) Close() {
	if h != nil && h.close != nil {
		h.close()
	}
}

func allowReadMethod(w http.ResponseWriter, r *http.Request) bool {
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		return true
	}
	w.Header().Set("Allow", "GET, HEAD")
	http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	return false
}

func runHealthcheck() int {
	url := envDefault("HEALTHCHECK_URL", "http://127.0.0.1:8080/healthz")
	client := http.Client{Timeout: 2 * time.Second}
	response, err := client.Get(url)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer response.Body.Close()
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		fmt.Fprintf(os.Stderr, "unexpected health status: %s\n", response.Status)
		return 1
	}
	return 0
}
