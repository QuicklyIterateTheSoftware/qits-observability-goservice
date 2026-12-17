// Command qits-observability-goservice is qits-observability in Go (qits-4041):
// OTLP receiver, quota-driven PostgreSQL declarative partition ring buffer,
// in-process sliding-window load shedding, live WebSocket stream fan-out,
// durable error issues, metric rules, and qits-toggles-gated cutover proxy
// to legacy Java qits-observability.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"qits.wohlben.eu/qits-eventstream-golib"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/health"
	"qits.wohlben.eu/qits-integrations-golib/httpx"
	"qits.wohlben.eu/qits-integrations-golib/telemetry"
	"qits.wohlben.eu/qits-integrations-golib/tlscert"
	"qits.wohlben.eu/qits-integrations-golib/tlsserve"
	"qits.wohlben.eu/qits-integrations-golib/toggles"
	"qits.wohlben.eu/qits-observability-goservice/internal/bus"
	"qits.wohlben.eu/qits-observability-goservice/internal/config"
	"qits.wohlben.eu/qits-observability-goservice/internal/ingress"
	"qits.wohlben.eu/qits-observability-goservice/internal/issues"
	"qits.wohlben.eu/qits-observability-goservice/internal/peers"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
	"qits.wohlben.eu/qits-observability-goservice/internal/server"
	"qits.wohlben.eu/qits-observability-goservice/internal/sourcemap"
	obs "qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
	"qits.wohlben.eu/qits-observability-goservice/internal/upstream"
	"qits.wohlben.eu/qits-observability-goservice/migrations"
)

const Publisher = "qits-observability-goservice"

func main() { os.Exit(start()) }

func start() int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	stopHangups := ignoreHangups(slog.Default())
	err := run(ctx, nil)
	stopHangups()
	stop()
	if err != nil {
		slog.Error("qits-observability-goservice stopped", "error", err)
		return 1
	}
	return 0
}

func ignoreHangups(log *slog.Logger) func() {
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range hup {
			log.Warn("ignored a SIGHUP: only SIGINT and SIGTERM stop this service")
		}
	}()
	return func() {
		signal.Stop(hup)
		close(hup)
		<-done
	}
}

func run(ctx context.Context, listening func(plain, secure net.Addr)) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	tokens, err := auth.FromEnv()
	if err != nil {
		return err
	}
	certificate, err := certificateFromEnv(cfg, tokens)
	if err != nil {
		return err
	}
	shutdown, err := telemetry.Setup(ctx, telemetry.Options{Tokens: tokens})
	switch {
	case errors.Is(err, telemetry.ErrNoEndpoint):
		shutdown = func(context.Context) error { return nil }
	case err != nil:
		return err
	}
	defer shutdown(context.Background())
	log := telemetry.Logger(Publisher)
	slog.SetDefault(log)

	pool, err := db.OpenFromEnv(ctx)
	if err != nil {
		return err
	}
	defer pool.Close()
	pool.Patience = cfg.DBRetryDeadline
	if _, err := migrations.Apply(ctx, pool); err != nil {
		return err
	}

	esCfg, err := db.ConfigFromPrefix("QITS_RESOURCE_EVENTSTREAM")
	if err != nil {
		return err
	}
	esdb, err := db.Open(ctx, esCfg)
	if err != nil {
		return err
	}
	defer esdb.Close()
	esdb.Patience = cfg.DBRetryDeadline
	if _, err := db.Migrate(ctx, esdb, eventstream.Migrations, db.MigrateOptions{}); err != nil {
		return err
	}

	var toggleClient *toggles.Client
	if cfg.ToggleSlug != "" && cfg.TogglesURL != "" {
		toggleClient, err = toggles.New(toggles.Options{
			URL:        cfg.TogglesURL,
			Tokens:     tokens,
			HTTP:       httpx.NewClient(nil),
			OnBehalfOf: func(ctx context.Context) string { return httpx.From(ctx).OnBehalfOf },
			Logger:     log,
		})
		if err != nil {
			return err
		}
	}

	proxy, err := upstream.New(cfg.JavaOrigin, toggleClient, cfg.ToggleSlug, cfg.ToggleDefaultOn, log)
	if err != nil {
		return err
	}

	ringStore := obs.NewRingStore(pool, obs.RingConfig{
		SegmentCount:        cfg.RingSegmentCount,
		KindQuotaBytes:      cfg.RingKindQuotaBytes,
		MaxTotalBytes:       cfg.MaxTotalBytes,
		MaxSpansPerSource:   cfg.MaxSpansPerSource,
		MaxLogsPerSource:    cfg.MaxLogsPerSource,
		MaxMetricSeries:     cfg.MaxMetricSeries,
		MaxPointsPerSeries:  cfg.MaxPointsPerSeries,
		WorkspaceTTL:        cfg.WorkspaceTTL,
		MaxSourcePartitions: cfg.MaxSourcePartitions,
		Log:                 log,
	})
	querySvc := &obs.QueryService{Ring: ringStore}
	shedder := obs.NewLoadShedder(cfg.ShedDefaultPerMin, cfg.ShedOverrides, nil)
	liveFeed := obs.NewLiveFeed(cfg.StreamQueueSize, cfg.StreamDispatchBacklog, log)
	defer liveFeed.Close()
	forwarder := obs.NewOtelForwarder(cfg.OtlpForwardURL, log)

	httpClient := httpx.NewClient(tokens)
	var smSource sourcemap.Source
	if cfg.SourceMapsEnabled && cfg.SourceMapsBaseURL != "" {
		smSource = &sourcemap.DocsSource{
			BaseURL:  cfg.SourceMapsBaseURL,
			Client:   httpClient,
			MaxBytes: cfg.SourceMapsMaxBytes,
		}
	}
	sourceMapper := sourcemap.NewMapper(smSource, log)
	fingerprinter := issues.NewFingerprinter(cfg.InAppPrefixes)

	pub := &bus.Publisher{}
	issueStore := issues.NewStore(pool, pub, log)
	issueAgg := issues.NewAggregator(fingerprinter, issueStore, cfg.IssuesMaxPending, nil, log)

	var declSource rules.DeclarationSource
	if cfg.GithostEnabled && cfg.GithostURL != "" {
		ghClient := httpx.NewClient(tokens)
		ghClient.Timeout = cfg.GithostTimeout
		declSource = &peers.GitHostBlobs{BaseURL: cfg.GithostURL, Client: ghClient}
	}
	var issueDesk rules.IssueDesk
	if cfg.ProjectsEnabled && cfg.ProjectsURL != "" {
		pjClient := httpx.NewClient(tokens)
		pjClient.Timeout = cfg.ProjectsTimeout
		issueDesk = &peers.ProjectsIssueDoors{BaseURL: cfg.ProjectsURL, Client: pjClient}
	}
	ruleStore := rules.NewStore(pool)
	rulesSvc := rules.NewService(ruleStore, querySvc, declSource, issueDesk, pub, cfg.BoardURL, cfg.RulesMaxPending, nil, log)
	if err := rulesSvc.RefreshInterests(ctx); err != nil {
		log.Warn("metric rules could not be loaded at startup", "error", err)
	}

	listeners := bus.Listeners(bus.Deps{
		Rules:       rulesSvc,
		Certificate: certificate,
		Log:         log,
	})
	esBus, err := eventstream.New(eventstream.Options{
		Tokens:        tokens,
		Client:        httpx.NewClient(nil),
		DB:            esdb,
		Causation:     func(ctx context.Context) string { return httpx.From(ctx).CausationID },
		WithCausation: httpx.WithCausation,
		OnBehalfOf:    func(ctx context.Context) string { return httpx.From(ctx).OnBehalfOf },
		Logger:        telemetry.Logger("eventstream"),
		Publisher:     Publisher,
		Listeners:     listeners,
	})
	if err != nil {
		return err
	}
	pub.SetBus(esBus)
	go esBus.Run(ctx)

	go runSchedules(ctx, cfg, proxy, ringStore, issueStore, issueAgg, rulesSvc, log)

	var probes health.Registry
	probes.AddReadiness("database", pool.Ping)
	probes.AddReadiness("eventstream database", esdb.Ping)
	if certificate != nil {
		probes.AddReadiness("public-certificate", func(context.Context) error {
			if !certificate.Ready() {
				return errors.New("no public certificate yet")
			}
			return nil
		})
	}

	validator := auth.NewValidator()
	appHandler := server.New(server.Deps{
		Auth:          validator,
		Ring:          ringStore,
		Query:         querySvc,
		Shedder:       shedder,
		LiveFeed:      liveFeed,
		Forwarder:     forwarder,
		SourceMapper:  sourceMapper,
		Fingerprinter: fingerprinter,
		IssueStore:    issueStore,
		IssueAgg:      issueAgg,
		Rules:         rulesSvc,
		Proxy:         proxy,
		Probes:        &probes,
		MaxBodyBytes:  cfg.MaxBodyBytes,
		Log:           log,
	})
	handler := ingress.Wrap(appHandler, ingressOptions(cfg, certificate, validator, tokens, log))

	plain, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return err
	}
	opts := tlsserve.Options{
		PlainListener: plain,
		Log:           log,
		Linger:        30 * time.Second,
		ShutdownDelay: -1,
	}
	var secure net.Addr
	if certificate != nil {
		go certificate.Run(ctx)
		tl, err := net.Listen("tcp", cfg.TLSAddr)
		if err != nil {
			plain.Close()
			return err
		}
		opts.Source, opts.TLSListener, opts.ShutdownDelay, secure = certificate, tl, 0, tl.Addr()
	}
	log.Info("qits-observability-goservice listening",
		"addr", plain.Addr().String(),
		"tls", secure != nil,
		"gate", certificate != nil && cfg.Ingress.Gate,
		"javaProxy", proxy.Enabled(),
		"toggleSlug", cfg.ToggleSlug)
	if listening != nil {
		listening(plain.Addr(), secure)
	}
	return tlsserve.Serve(ctx, handler, opts)
}

func runSchedules(
	ctx context.Context,
	cfg config.Config,
	proxy *upstream.Proxy,
	ring *obs.RingStore,
	issueStore *issues.Store,
	issueAgg *issues.Aggregator,
	rulesSvc *rules.Service,
	log *slog.Logger,
) {
	issueFlush := time.NewTicker(positiveDuration(cfg.IssuesFlushEvery, 10*time.Second))
	issuePurge := time.NewTicker(positiveDuration(cfg.IssuesPurgeEvery, time.Hour))
	ruleFlush := time.NewTicker(positiveDuration(cfg.RulesFlushEvery, 10*time.Second))
	ruleEval := time.NewTicker(positiveDuration(cfg.RulesEvaluateEvery, 30*time.Second))
	rulePurge := time.NewTicker(positiveDuration(cfg.RulesPurgeEvery, 5*time.Minute))
	ruleIssues := time.NewTicker(positiveDuration(cfg.RulesIssueEvery, 30*time.Second))
	wsCleanup := time.NewTicker(positiveDuration(cfg.WorkspaceCleanupTick, 5*time.Minute))

	defer issueFlush.Stop()
	defer issuePurge.Stop()
	defer ruleFlush.Stop()
	defer ruleEval.Stop()
	defer rulePurge.Stop()
	defer ruleIssues.Stop()
	defer wsCleanup.Stop()

	for {
		select {
		case <-ctx.Done():
			// Best-effort final flush on shutdown.
			fCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			issueAgg.Flush(fCtx)
			rulesSvc.FlushPoints(fCtx)
			cancel()
			return
		case <-issueFlush.C:
			issueAgg.Flush(ctx)
		case <-issuePurge.C:
			if _, err := issueStore.PurgeHoursBefore(ctx, time.Now().UTC().Add(-cfg.IssuesHourRetain)); err != nil {
				log.Warn("error-issue hour purge failed", "error", err)
			}
		case <-ruleFlush.C:
			rulesSvc.FlushPoints(ctx)
		case <-ruleEval.C:
			if proxy == nil || proxy.UseGo(ctx) {
				if _, err := rulesSvc.EvaluateAll(ctx); err != nil {
					log.Warn("metric-rule evaluation failed", "error", err)
				}
			}
		case <-rulePurge.C:
			if err := rulesSvc.Purge(ctx, cfg.RulesTransitionRetain); err != nil {
				log.Warn("metric-rule purge failed", "error", err)
			}
		case <-ruleIssues.C:
			// Reconcile CRIT work issues only when Go owns observability so Java and Go
			// never double-file work issues during cutover.
			if proxy == nil || proxy.UseGo(ctx) {
				rulesSvc.ReconcileIssues(ctx)
			}
		case <-wsCleanup.C:
			if dropped, err := ring.CleanupIdleWorkspaces(ctx); err != nil {
				log.Warn("workspace partition TTL cleanup failed", "error", err)
			} else if len(dropped) > 0 {
				log.Info("dropped idle workspace telemetry partitions", "count", len(dropped))
			}
		}
	}
}

func positiveDuration(d, def time.Duration) time.Duration {
	if d <= 0 {
		return def
	}
	return d
}

func certificateFromEnv(cfg config.Config, tokens tlscert.TokenSource) (*tlscert.Holder, error) {
	if !cfg.Ingress.TLS {
		return nil, nil
	}
	if strings.TrimSpace(os.Getenv(tlscert.EnvCertFile)) == "" && strings.TrimSpace(os.Getenv(tlscert.EnvKeyFile)) == "" {
		return nil, nil
	}
	return tlscert.New(tlscert.Options{Tokens: tokens})
}

func ingressOptions(cfg config.Config, certificate *tlscert.Holder, validator *auth.Validator,
	tokens *auth.ClientCredentials, log *slog.Logger) ingress.Options {
	if certificate == nil {
		return ingress.Options{}
	}
	o := ingress.Options{CORS: cfg.Ingress.CORS, Domain: cfg.Domain}
	if cfg.Ingress.Gate {
		o.Gate = &auth.Normalizer{Validator: validator, Client: tokens, Log: log}
	}
	return o
}
