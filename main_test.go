package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
	"qits.wohlben.eu/qits-integrations-golib/tlscert"
	"qits.wohlben.eu/qits-observability-goservice/internal/config"
	"qits.wohlben.eu/qits-observability-goservice/internal/peers"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
	obs "qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

func TestMain(m *testing.M) { testkit.Main(m) }

var dbSeq atomic.Int64

// freshDB creates an empty database on the embedded Postgres and returns its URL.
func freshDB(t *testing.T) string {
	t.Helper()
	ctx := context.Background()
	admin := pgtest.DSN(t)
	name := fmt.Sprintf("obs_main_%d_%d", os.Getpid(), dbSeq.Add(1))
	conn, err := pgx.Connect(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(admin)
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	return u.String()
}

// serviceEnv points every variable run reads at local fakes: the embedded
// Postgres for both databases, a fake IdP, fake githost/projects/docs peers,
// loopback listeners, no telemetry export and the eventstream off.
func serviceEnv(t *testing.T) *testkit.Idp {
	t.Helper()
	idp := testkit.NewIdp(t)
	peer := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(peer.Close)
	for k, v := range map[string]string{
		"QITS_DOMAIN":                            "",
		"QITS_TELEMETRY_ENDPOINT":                "",
		"QITS_ENVIRONMENT":                       "dev",
		"QITS_RESOURCE_IDP_URL":                  idp.URL,
		"QITS_RESOURCE_IDP_CLIENT_ID":            "qits-observability",
		"QITS_RESOURCE_IDP_CLIENT_SECRET":        "secret",
		"QITS_RESOURCE_DB_URL":                   freshDB(t),
		"QITS_RESOURCE_EVENTSTREAM_URL":          freshDB(t),
		"QITS_EVENTSTREAM_ENABLED":               "false",
		"QITS_EVENTSTREAM_NAME_PREFIX":           "",
		"QITS_ADDR":                              "127.0.0.1:0",
		"QITS_TLS_ADDR":                          "127.0.0.1:0",
		"QITS_INGRESS_TLS_ENABLED":               "false",
		"QITS_OBSERVABILITY_GITHOST_URL":         peer.URL,
		"QITS_OBSERVABILITY_PROJECTS_URL":        peer.URL + "/projects/api",
		"QITS_OBSERVABILITY_SOURCEMAPS_BASE_URL": peer.URL + "/docs",
		"QITS_CERTIFICATES_CLIENT_URL":           "",
		tlscert.EnvCertFile:                      "",
		tlscert.EnvKeyFile:                       "",
		"OTEL_EXPORTER_OTLP_ENDPOINT":            "",
	} {
		t.Setenv(k, v)
	}
	return idp
}

// selfSigned writes a certificate and key for localhost valid now.
func selfSigned(t *testing.T) (certFile, keyFile string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(42),
		Subject:      pkix.Name{CommonName: "localhost"},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	kder, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certFile, keyFile = filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: kder}), 0o600); err != nil {
		t.Fatal(err)
	}
	return certFile, keyFile
}

type started struct {
	plain, secure net.Addr
	done          chan error
	cancel        context.CancelFunc
}

// startRun starts run in a goroutine and waits for it to listen.
func startRun(t *testing.T) *started {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	s := &started{done: make(chan error, 1), cancel: cancel}
	ready := make(chan struct{})
	go func() {
		s.done <- run(ctx, func(plain, secure net.Addr) {
			s.plain, s.secure = plain, secure
			close(ready)
		})
	}()
	select {
	case <-ready:
	case err := <-s.done:
		cancel()
		t.Fatalf("run returned before listening: %v", err)
	case <-time.After(30 * time.Second):
		cancel()
		t.Fatal("run did not listen within 30s")
	}
	t.Cleanup(cancel)
	return s
}

// stop cancels run and asserts it returns nil promptly.
func (s *started) stop(t *testing.T) {
	t.Helper()
	s.cancel()
	select {
	case err := <-s.done:
		if err != nil {
			t.Fatalf("run returned %v on shutdown", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("run did not return within 15s of cancellation")
	}
}

func status(t *testing.T, client *http.Client, rawURL, token string) int {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, rawURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, res.Body)
	res.Body.Close()
	return res.StatusCode
}

// run serves plain HTTP with the whole service wired: the start probe
// answers, a gated door refuses an anonymous caller and admits a token from
// the IdP, and cancelling the context stops it cleanly.
func TestRunServesAndStopsOnCancel(t *testing.T) {
	idp := serviceEnv(t)
	// A fast evaluation tick asks the (disabled, so caught-up) bus whether
	// queued releases may load.
	t.Setenv("QITS_OBSERVABILITY_RULES_EVALUATE_INTERVAL", "5ms")
	s := startRun(t)
	if s.secure != nil {
		t.Fatalf("no certificate, no TLS listener: %v", s.secure)
	}
	base := "http://" + s.plain.String()
	if got := status(t, http.DefaultClient, base+"/observability/q/health/started", ""); got != http.StatusOK {
		t.Fatalf("started = %d", got)
	}
	if got := status(t, http.DefaultClient, base+"/observability/api/error-issues", ""); got != http.StatusUnauthorized {
		t.Fatalf("anonymous error-issues = %d, want 401", got)
	}
	if got := status(t, http.DefaultClient, base+"/observability/api/error-issues", idp.Mint(t, "alice", "qits:admin")); got != http.StatusOK {
		t.Fatalf("admin error-issues = %d, want 200", got)
	}
	time.Sleep(50 * time.Millisecond) // a few evaluation ticks
	s.stop(t)
}

// With the deployer's certificate, run serves TLS on its own listener behind
// the ingress gate, and still stops cleanly.
func TestRunServesTLSBehindTheGate(t *testing.T) {
	serviceEnv(t)
	certFile, keyFile := selfSigned(t)
	t.Setenv("QITS_INGRESS_TLS_ENABLED", "true")
	t.Setenv("QITS_INGRESS_AUTH_ENABLED", "true")
	t.Setenv(tlscert.EnvCertFile, certFile)
	t.Setenv(tlscert.EnvKeyFile, keyFile)
	s := startRun(t)
	if s.secure == nil {
		t.Fatal("a certificate must open the TLS listener")
	}
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}} //nolint:gosec // self-signed test certificate
	base := "https://" + s.secure.String()
	if got := status(t, client, base+"/observability/q/health/started", ""); got != http.StatusOK {
		t.Fatalf("started over TLS = %d", got)
	}
	if got := status(t, client, base+"/observability/api/error-issues", ""); got != http.StatusUnauthorized {
		t.Fatalf("anonymous error-issues over TLS = %d, want 401", got)
	}
	// The deployer's certificate is ready, so readiness reports it up.
	if got := status(t, client, base+"/observability/q/health/ready", ""); got != http.StatusOK {
		t.Fatalf("ready over TLS = %d", got)
	}
	s.stop(t)
}

// Every configuration run cannot start with is its error, never a panic.
func TestRunRefusesBadConfiguration(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()

	for _, tc := range []struct {
		name    string
		env     map[string]string
		tls     bool
		prepare func(t *testing.T) // runs after the environment is set
		timeout time.Duration
		want    string
	}{
		{name: "no idp client", env: map[string]string{"QITS_RESOURCE_IDP_CLIENT_ID": ""}, want: "no idp client"},
		{name: "bad certificate files", env: map[string]string{"QITS_INGRESS_TLS_ENABLED": "true",
			tlscert.EnvCertFile: "/nonexistent.crt", tlscert.EnvKeyFile: "/nonexistent.key"}, want: "refusing to start"},
		{name: "no database", env: map[string]string{"QITS_RESOURCE_DB_URL": ""}, want: "QITS_RESOURCE_DB_URL"},
		{name: "database refuses the migrations", prepare: func(t *testing.T) {
			preCreate(t, os.Getenv("QITS_RESOURCE_DB_URL"), "CREATE TABLE error_issue (x int)")
		}, want: "error_issue"},
		{name: "no eventstream database", env: map[string]string{"QITS_RESOURCE_EVENTSTREAM_URL": ""}, want: "QITS_RESOURCE_EVENTSTREAM_URL"},
		{name: "unreachable eventstream database", env: map[string]string{"QITS_RESOURCE_EVENTSTREAM_URL": "postgres://127.0.0.1:1/nothing"},
			timeout: 3 * time.Second},
		{name: "eventstream database refuses its migrations", prepare: func(t *testing.T) {
			preCreate(t, os.Getenv("QITS_RESOURCE_EVENTSTREAM_URL"), "CREATE TABLE outbox_event (x int)")
		}, want: "outbox_event"},
		{name: "bad eventstream name prefix", env: map[string]string{"QITS_EVENTSTREAM_NAME_PREFIX": "1 bad"}, want: "NAME_PREFIX"},
		{name: "plain address taken", env: map[string]string{"QITS_ADDR": occupied.Addr().String()}, want: "address already in use"},
		{name: "tls address taken", env: map[string]string{"QITS_TLS_ADDR": occupied.Addr().String()}, tls: true, want: "address already in use"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			serviceEnv(t)
			t.Setenv("QITS_DB_RETRY_DEADLINE", "1s")
			if tc.tls {
				certFile, keyFile := selfSigned(t)
				t.Setenv("QITS_INGRESS_TLS_ENABLED", "true")
				t.Setenv(tlscert.EnvCertFile, certFile)
				t.Setenv(tlscert.EnvKeyFile, keyFile)
			}
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			if tc.prepare != nil {
				tc.prepare(t)
			}
			timeout := tc.timeout
			if timeout == 0 {
				timeout = 30 * time.Second
			}
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			err := run(ctx, func(net.Addr, net.Addr) { t.Error("run must not listen") })
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("run = %v, want an error containing %q", err, tc.want)
			}
		})
	}
}

func preCreate(t *testing.T, dsn, sql string) {
	t.Helper()
	conn, err := pgx.Connect(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	if _, err := conn.Exec(context.Background(), sql); err != nil {
		t.Fatal(err)
	}
}

// start is main without the exit: 1 when run fails.
func TestStartReportsFailure(t *testing.T) {
	serviceEnv(t)
	t.Setenv("QITS_RESOURCE_IDP_CLIENT_ID", "")
	if code := start(); code != 1 {
		t.Fatalf("start = %d, want 1", code)
	}
}

// start stops on SIGTERM and answers 0.
func TestStartStopsOnSIGTERM(t *testing.T) {
	serviceEnv(t)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	t.Setenv("QITS_ADDR", addr)

	done := make(chan int, 1)
	go func() { done <- start() }()
	// Listening comes after start's signal handler is installed, so the
	// SIGTERM below reaches it rather than ending the test binary.
	waitFor(t, "start to listen", func() bool {
		res, err := http.Get("http://" + addr + "/observability/q/health/started")
		if err != nil {
			return false
		}
		res.Body.Close()
		return res.StatusCode == http.StatusOK
	})
	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("start = %d, want 0", code)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("start did not return after SIGTERM")
	}
}

func TestPositiveDuration(t *testing.T) {
	for _, tc := range []struct{ in, def, want time.Duration }{
		{0, time.Second, time.Second},
		{-time.Minute, time.Second, time.Second},
		{time.Millisecond, time.Second, time.Millisecond},
	} {
		if got := positiveDuration(tc.in, tc.def); got != tc.want {
			t.Errorf("positiveDuration(%v, %v) = %v, want %v", tc.in, tc.def, got, tc.want)
		}
	}
}

type staticTokens struct{}

func (staticTokens) Token(context.Context) (string, error) { return "svc", nil }

func TestCertificateFromEnv(t *testing.T) {
	t.Setenv(tlscert.EnvCertFile, "")
	t.Setenv(tlscert.EnvKeyFile, "")
	t.Setenv("QITS_CERTIFICATES_CLIENT_URL", "")
	t.Setenv("QITS_DOMAIN", "")

	off := config.Config{}
	if h, err := certificateFromEnv(off, staticTokens{}); h != nil || err != nil {
		t.Fatalf("TLS off: %v %v", h, err)
	}
	on := config.Config{Ingress: config.IngressConfig{TLS: true}}
	if h, err := certificateFromEnv(on, staticTokens{}); h != nil || err != nil {
		t.Fatalf("no files named: %v %v", h, err)
	}
	certFile, keyFile := selfSigned(t)
	t.Setenv(tlscert.EnvCertFile, certFile)
	t.Setenv(tlscert.EnvKeyFile, keyFile)
	h, err := certificateFromEnv(on, staticTokens{})
	if err != nil || h == nil || !h.Ready() {
		t.Fatalf("files named: %v %v", h, err)
	}
	t.Setenv(tlscert.EnvCertFile, "")
	if _, err := certificateFromEnv(on, staticTokens{}); err == nil {
		t.Fatal("half a pair must fail")
	}
}

func TestIngressOptions(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	v := &auth.Validator{}
	tokens := &auth.ClientCredentials{}
	cfg := config.Config{Domain: "example.test", Ingress: config.IngressConfig{TLS: true, Gate: true, CORS: true}}

	if o := ingressOptions(cfg, nil, v, tokens, log); o.Gate != nil || o.CORS || o.Domain != "" {
		t.Fatalf("no certificate, no ingress features: %+v", o)
	}
	t.Setenv("QITS_CERTIFICATES_CLIENT_URL", "")
	t.Setenv("QITS_DOMAIN", "")
	certFile, keyFile := selfSigned(t)
	h, err := tlscert.New(tlscert.Options{Tokens: staticTokens{}, CertFile: certFile, KeyFile: keyFile, Log: log})
	if err != nil {
		t.Fatal(err)
	}
	o := ingressOptions(cfg, h, v, tokens, log)
	if o.Gate == nil || o.Gate.Validator != v || o.Gate.Client != tokens || !o.CORS || o.Domain != "example.test" {
		t.Fatalf("gated: %+v", o)
	}
	cfg.Ingress.Gate, cfg.Ingress.CORS = false, false
	if o := ingressOptions(cfg, h, v, tokens, log); o.Gate != nil || o.CORS {
		t.Fatalf("gate off: %+v", o)
	}
}

// syncBuffer is a log sink safe to read while a goroutine writes.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A SIGHUP is logged and ignored, not fatal, until the returned stop.
func TestIgnoreHangups(t *testing.T) {
	var buf syncBuffer
	stop := ignoreHangups(slog.New(slog.NewTextHandler(&buf, nil)))
	if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the SIGHUP warning", func() bool { return strings.Contains(buf.String(), "ignored a SIGHUP") })
	stop()
}

type declSource map[string]*peers.Blob

func (d declSource) Read(_ context.Context, _, _, ver, path string) (*peers.Blob, error) {
	return d[ver+"|"+path], nil
}

const rulesYAML = `rules:
  - id: target-disk-free-bytes
    description: free disk bytes
    metric: qits.targets.storage.free.min
    aggregation: max
    window: 2m
    warn: 26843545600
    crit: 12884901888
    direction: below
`

func tinyIntervals() config.Config {
	const d = 2 * time.Millisecond
	return config.Config{
		IssuesFlushEvery: d, IssuesPurgeEvery: d, IssuesHourRetain: time.Hour,
		RulesFlushEvery: d, RulesEvaluateEvery: d, RulesPurgeEvery: d, RulesIssueEvery: d,
		RulesTransitionRetain: time.Hour,
		WorkspaceCleanupTick:  d, MemoryFlushEvery: d, MemoryPruneEvery: d, MemoryRetain: time.Hour,
	}
}

// runSchedules runs every periodic job on its tick: it loads queued releases
// once caught up, drops idle workspace partitions, logs (never stops on)
// failures, and returns once its context ends.
func TestRunSchedules(t *testing.T) {
	ctx := context.Background()
	env := testkit.Start(t)
	var buf syncBuffer
	log := slog.New(slog.NewTextHandler(&buf, nil))

	svc := rules.NewService(env.RuleStore, env.Query, declSource{
		"2026.1220.1|.config/qits/observability.yml": {Text: rulesYAML},
	}, nil, nil, "", 0, env.Clock.Now, log)
	if err := svc.QueueRelease(ctx, rules.Release{RepositoryID: "repo-1", ProjectID: "qits", RepoName: "qits-system-goservice",
		Version: "2026.1220.1", PackageType: "docker", PackageName: "qits/qits-system-go"}); err != nil {
		t.Fatal(err)
	}

	// A workspace partition that is idle past the TTL.
	at := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	env.Clock.FixAt(at)
	if err := env.Ring.AddLogs(ctx, []obs.StoredLog{{
		EpochNanos: at.UnixNano(), SeverityNumber: 9, Body: "hi", ServiceName: "ws-svc",
		ResourceAttributes: map[string]string{"service.name": "ws-svc", obs.RepositoryAttribute: "repo-9", obs.WorkspaceAttribute: "ws-1"},
		ReceivedAtMillis:   at.UnixMilli(),
	}}); err != nil {
		t.Fatal(err)
	}
	env.Clock.FixAt(at.Add(48 * time.Hour))

	var catching atomic.Bool
	catching.Store(true)
	caughtUp := func(context.Context) error {
		if catching.Load() {
			return fmt.Errorf("catching up")
		}
		return nil
	}

	runFor := func(cfg config.Config, until func() bool, what string) {
		t.Helper()
		rctx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			runSchedules(rctx, cfg, env.Ring, env.IssueStore, env.IssueAgg, svc, caughtUp, env.Memory, log)
		}()
		waitFor(t, what, until)
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("runSchedules did not return after cancellation")
		}
	}

	// While catching up nothing queued loads.
	runFor(tinyIntervals(), func() bool { return strings.Contains(buf.String(), "dropped idle workspace") }, "the workspace cleanup")
	if list, _ := svc.List(ctx, nil, nil, nil); len(list) != 0 {
		t.Fatalf("a queued release loaded while catching up: %+v", list)
	}
	catching.Store(false)
	runFor(tinyIntervals(), func() bool { return strings.Contains(buf.String(), "loaded queued releases") }, "the queued release")
	if list, _ := svc.List(ctx, nil, nil, nil); len(list) != 1 {
		t.Fatalf("the queued release did not load: %+v", list)
	}

	// With the database gone, every job logs its failure and the loop goes on.
	if err := svc.QueueRelease(ctx, rules.Release{RepositoryID: "repo-2", ProjectID: "qits", RepoName: "r2",
		Version: "2026.1220.2", PackageType: "docker", PackageName: "qits/r2"}); err != nil {
		t.Fatal(err)
	}
	env.Pool.Close()
	runFor(tinyIntervals(), func() bool {
		s := buf.String()
		return strings.Contains(s, "hour purge failed") && strings.Contains(s, "metric-rule purge failed") &&
			strings.Contains(s, "memory table prune failed") && strings.Contains(s, "partition TTL cleanup failed") &&
			strings.Contains(s, "metric-rule evaluation failed") && strings.Contains(s, "queued releases' metric rules failed")
	}, "every job's failure")

	// Zero intervals take the defaults; the loop still stops on cancel.
	rctx, cancel := context.WithCancel(ctx)
	cancel()
	runSchedules(rctx, config.Config{}, env.Ring, env.IssueStore, env.IssueAgg, svc, caughtUp, env.Memory, log)
}
