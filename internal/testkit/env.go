package testkit

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"log/slog"
	"maps"
	"math/big"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/health"
	"qits.wohlben.eu/qits-observability-goservice/internal/issues"
	"qits.wohlben.eu/qits-observability-goservice/internal/memory"
	"qits.wohlben.eu/qits-observability-goservice/internal/peers"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
	"qits.wohlben.eu/qits-observability-goservice/internal/server"
	"qits.wohlben.eu/qits-observability-goservice/internal/sourcemap"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
	"qits.wohlben.eu/qits-observability-goservice/internal/usage"
)

// Idp is a fake qits-idp signing RS256 tokens for contract and integration tests.
type Idp struct {
	URL string
	key *rsa.PrivateKey
	srv *httptest.Server
}

// NewIdp starts a fake qits-idp for the duration of t.
func NewIdp(t testing.TB) *Idp {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	idp := &Idp{key: key}
	mux := http.NewServeMux()
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	idp.srv = srv
	idp.URL = srv.URL + "/idp"
	mux.HandleFunc("GET /idp/.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{
			"issuer":   idp.URL,
			"jwks_uri": idp.URL + "/jwks",
		})
	})
	mux.HandleFunc("GET /idp/jwks", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"keys": []map[string]string{{
				"kty": "RSA",
				"kid": "k1",
				"use": "sig",
				"n":   base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
				"e":   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
			}},
		})
	})
	return idp
}

// Validator returns an auth.Validator trusting this fake IDP.
func (i *Idp) Validator() *auth.Validator { return &auth.Validator{IdpURL: i.URL} }

// Mint signs a JWT for sub holding roles.
func (i *Idp) Mint(t testing.TB, sub string, roles ...string) string {
	t.Helper()
	return i.MintWith(t, sub, nil, roles...)
}

// MintWith is Mint with more claims, such as project and context_kind.
func (i *Idp) MintWith(t testing.TB, sub string, claims map[string]any, roles ...string) string {
	t.Helper()
	c := jwt.MapClaims{
		"iss":    i.URL,
		"aud":    auth.Audience,
		"sub":    sub,
		"exp":    time.Now().Add(time.Hour).Unix(),
		"iat":    time.Now().Unix(),
		"groups": roles,
	}
	maps.Copy(c, claims)
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, c)
	tok.Header["kid"] = "k1"
	s, err := tok.SignedString(i.key)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// Clock is a controllable clock for deterministic provider states and tests.
type Clock struct {
	mu    sync.RWMutex
	fixed *time.Time
}

// Now returns the fixed instant or time.Now().UTC().
func (c *Clock) Now() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.fixed != nil {
		return *c.fixed
	}
	return time.Now().UTC()
}

// FixAt pins the clock to t.
func (c *Clock) FixAt(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	u := t.UTC()
	c.fixed = &u
}

// Release restores real wall clock time.
func (c *Clock) Release() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.fixed = nil
}

// PublishedEvent is one event the service handed to its publisher.
type PublishedEvent struct {
	Name    string
	Payload any
}

// Publisher keeps every event the service publishes, in place of the bus.
type Publisher struct {
	mu     sync.Mutex
	events []PublishedEvent
}

// Publish keeps the event.
func (p *Publisher) Publish(_ context.Context, name string, payload any) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.events = append(p.events, PublishedEvent{Name: name, Payload: payload})
	return nil
}

// Names are the names of the events kept, in order.
func (p *Publisher) Names() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	names := make([]string, len(p.events))
	for i, e := range p.events {
		names[i] = e.Name
	}
	return names
}

// Take returns the events kept and forgets them, in one step.
func (p *Publisher) Take() []PublishedEvent {
	p.mu.Lock()
	defer p.mu.Unlock()
	events := p.events
	p.events = nil
	return events
}

// Env is a fully wired qits-observability-goservice test environment.
type Env struct {
	Pool          *db.Pool
	Idp           *Idp
	Clock         *Clock
	Ring          *telemetry.RingStore
	Query         *telemetry.QueryService
	Shedder       *telemetry.LoadShedder
	LiveFeed      *telemetry.LiveFeed
	Fingerprinter *issues.Fingerprinter
	IssueStore    *issues.Store
	IssueAgg      *issues.Aggregator
	RuleStore     *rules.Store
	Rules         *rules.Service
	Memory        *memory.Tracker
	Usage         *usage.Store
	Publisher     *Publisher
	Server        *httptest.Server
	URL           string
}

// The ids and the slugs of the projects the server knows.
const (
	ProjectID   = "00000000-0000-4000-8000-0000000000b1"
	ProjectSlug = "contract"
	PlatformID  = "00000000-0000-4000-8000-0000000000c3"
)

func projects(context.Context) ([]peers.Project, error) {
	return []peers.Project{
		{Slug: ProjectSlug, Name: "Contract", ID: ProjectID},
		{Slug: "qits", Name: "The platform", ID: PlatformID},
	}, nil
}

func projectSlug(_ context.Context, id string) (string, error) {
	return map[string]string{ProjectID: ProjectSlug, PlatformID: "qits"}[id], nil
}

// Start boots a migrated DB, fake IDP, and the full HTTP server.
func Start(t *testing.T) *Env {
	t.Helper()
	pool := OpenDB(t)
	idp := NewIdp(t)
	clk := &Clock{}
	log := slog.Default()

	ring := telemetry.NewRingStore(pool, telemetry.RingConfig{
		SegmentCount:        10,
		KindQuotaBytes:      5 * 1024 * 1024,
		MaxMetricSeries:     500,
		MaxPointsPerSeries:  120,
		WorkspaceTTL:        24 * time.Hour,
		MaxSourcePartitions: 200,
		Now:                 clk.Now,
		Log:                 log,
	})
	query := &telemetry.QueryService{Ring: ring, Now: clk.Now}
	shedder := telemetry.NewLoadShedder(6000, nil, clk.Now)
	liveFeed := telemetry.NewLiveFeed(256, 1024, log)
	t.Cleanup(liveFeed.Close)

	pub := &Publisher{}
	fp := issues.NewFingerprinter(nil)
	issueStore := issues.NewStore(pool, pub, log)
	issueAgg := issues.NewAggregator(fp, issueStore, 1000, clk.Now, log)

	ruleStore := rules.NewStore(pool)
	rulesSvc := rules.NewService(ruleStore, query, nil, nil, pub, "https://qits.example", 10000, clk.Now, log)
	memoryTracker := memory.NewTracker(pool, clk.Now, log)
	containerUsage, err := usage.New(pool, usage.FromSystem, clk.Now, log)
	if err != nil {
		t.Fatal(err)
	}

	h := server.New(server.Deps{
		Auth:            idp.Validator(),
		Ring:            ring,
		Query:           query,
		Shedder:         shedder,
		LiveFeed:        liveFeed,
		SourceMapper:    sourcemap.NewMapper(nil, log),
		Fingerprinter:   fp,
		IssueStore:      issueStore,
		IssueAgg:        issueAgg,
		Rules:           rulesSvc,
		Memory:          memoryTracker,
		Usage:           containerUsage,
		Probes:          &health.Registry{},
		Projects:        projects,
		ProjectSlug:     projectSlug,
		WorkspaceIngest: true,
		Environment:     "dev",
		Now:             clk.Now,
		Log:             log,
	})
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)

	return &Env{
		Pool:          pool,
		Idp:           idp,
		Clock:         clk,
		Ring:          ring,
		Query:         query,
		Shedder:       shedder,
		LiveFeed:      liveFeed,
		Fingerprinter: fp,
		IssueStore:    issueStore,
		IssueAgg:      issueAgg,
		RuleStore:     ruleStore,
		Rules:         rulesSvc,
		Memory:        memoryTracker,
		Usage:         containerUsage,
		Publisher:     pub,
		Server:        srv,
		URL:           srv.URL,
	}
}

// Reset clears every telemetry partition, error issue, and metric rule table.
func (e *Env) Reset(t testing.TB) {
	t.Helper()
	ctx := context.Background()
	e.Shedder.Reset()
	if err := e.Ring.Clear(ctx); err != nil {
		t.Fatalf("clear ring: %v", err)
	}
	if err := e.IssueStore.Clear(ctx); err != nil {
		t.Fatalf("clear error issues: %v", err)
	}
	if err := e.RuleStore.Clear(ctx); err != nil {
		t.Fatalf("clear metric rules: %v", err)
	}
	if err := e.Usage.Clear(ctx); err != nil {
		t.Fatalf("clear what containers use: %v", err)
	}
	if err := e.Memory.Clear(ctx); err != nil {
		t.Fatalf("clear the memory table: %v", err)
	}
}
