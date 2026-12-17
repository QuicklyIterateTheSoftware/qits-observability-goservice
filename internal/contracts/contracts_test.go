package contracts_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/pact-foundation/pact-go/v2/models"
	"github.com/pact-foundation/pact-go/v2/provider"
	"gopkg.in/yaml.v3"

	certificatesgoldenmasters "qits.wohlben.eu/qits-certificates-golden-masters"
	eventsgoldenmasters "qits.wohlben.eu/qits-events-golden-masters"
	"qits.wohlben.eu/qits-eventstream-golib"
	githostgoldenmasters "qits.wohlben.eu/qits-githost-golden-masters"
	idpgoldenmasters "qits.wohlben.eu/qits-idp-golden-masters"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/contracts"
	"qits.wohlben.eu/qits-integrations-golib/tlscert"
	projectsgoldenmasters "qits.wohlben.eu/qits-projects-golden-masters"

	"qits.wohlben.eu/qits-observability-goservice/internal/bus"
	"qits.wohlben.eu/qits-observability-goservice/internal/peers"
	"qits.wohlben.eu/qits-observability-goservice/internal/server"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

func TestMain(m *testing.M) { testkit.Main(m) }

func start(t *testing.T) (*testkit.Env, *providerStates, func(*http.Request)) {
	env := testkit.Start(t)
	bearer := env.Idp.Mint(t, "operator", "qits:admin", "qits:system")
	prepare := func(r *http.Request) {
		r.Header.Set("Authorization", "Bearer "+bearer)
	}
	return env, &providerStates{t: t, env: env}, prepare
}

// TestOpenAPI verifies that every operation in docs/openapi.yml is routed by
// server.Register and every routed HTTP-method pattern is documented.
func TestOpenAPI(t *testing.T) {
	contracts.CheckOpenAPI(t, contracts.OpenAPIOptions{
		Register: func(mux contracts.Mux) {
			server.Register(mux, server.Deps{})
		},
	})
}

// TestGoldenMasters replays all 7 provider states and 25 recorded operations
// in golden-masters/index.json against the PostgreSQL-backed Go service.
func TestGoldenMasters(t *testing.T) {
	env, s, prepare := start(t)
	handlers := s.handlers()
	contracts.CheckGoldenMasters(t, contracts.GoldenOptions{
		BaseURL: env.URL,
		Prepare: prepare,
		Published: func() []string {
			// All events (ErrorIssueOpened, ErrorIssueRegressed, RuleStateChanged)
			// are published asynchronously off the request thread.
			return nil
		},
		Setup: func(t *testing.T, state string) map[string]any {
			setup, ok := handlers[state]
			if !ok {
				t.Fatalf("no provider state %q", state)
			}
			s.t = t
			env.Reset(t)
			return setup()
		},
	})
}

// TestConsumerPacts verifies every deployed and rollback consumer pact published
// against contracts.provider (qits-observability-goservice) or contracts.former-providers
// (qits-observability-service) so no consumer goes unverified during cutover.
func TestConsumerPacts(t *testing.T) {
	providers := pactProviders(t)
	dirs, total := map[string]string{}, 0
	for _, name := range providers {
		dir := os.Getenv(contracts.DeployedPactsDirEnv)
		if dir == "" {
			dir = contracts.FetchDeployedPacts(t, name)
		}
		files, err := contracts.FindPacts(name, nil, dir)
		if err != nil {
			t.Fatal(err)
		}
		if len(files) == 0 {
			t.Logf("no deployed consumer has a pact for %s", name)
			continue
		}
		dirs[name], total = dir, total+len(files)
	}
	if total == 0 {
		t.Fatalf("no deployed consumer has a pact for any of %v, so nothing is verified", providers)
	}

	env, s, prepare := start(t)
	handlers := models.StateHandlers{}
	for name, setup := range s.handlers() {
		setup := setup
		handlers[name] = func(setUp bool, _ models.ProviderState) (models.ProviderStateResponse, error) {
			if !setUp {
				return nil, nil
			}
			s.t = t
			env.Reset(t)
			return models.ProviderStateResponse(setup()), nil
		}
	}
	for _, name := range providers {
		dir, ok := dirs[name]
		if !ok {
			continue
		}
		t.Run(name, func(t *testing.T) {
			contracts.Verify(t, contracts.Options{
				Provider:         name,
				DeployedPactsDir: dir,
				Required:         true,
				Request: provider.VerifyRequest{
					ProviderBaseURL: env.URL,
					StateHandlers:   handlers,
					RequestFilter: func(next http.Handler) http.Handler {
						return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
							if r.Header.Get("Authorization") == "" {
								prepare(r)
							}
							next.ServeHTTP(w, r)
						})
					},
				},
			})
		})
	}
}

func pactProviders(t *testing.T) []string {
	t.Helper()
	root := contracts.RepositoryRoot(".")
	d, err := contracts.ReadDeclaration(root)
	if err != nil {
		t.Fatal(err)
	}
	if !d.ProviderDeclared {
		t.Fatalf("%s declares no contracts.provider", contracts.ReleaseConfig)
	}
	raw, err := os.ReadFile(filepath.Join(root, contracts.ReleaseConfig))
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Contracts struct {
			FormerProviders []string `yaml:"former-providers"`
		} `yaml:"contracts"`
	}
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	return append([]string{d.Provider}, doc.Contracts.FormerProviders...)
}

func ownPacts(t *testing.T) []contracts.ConsumerPact {
	githostGM := contracts.MustReadGoldenMasters(t, githostgoldenmasters.FS, "qits-githost-goservice")
	projectsGM := contracts.MustReadGoldenMasters(t, projectsgoldenmasters.FS, "qits-projects-goservice")

	githostPact := githostGM.Pact(t, "qits-observability-goservice", nil,
		contracts.GoldenRow{
			Trigger:      contracts.OnEvent("SoftwareRelease"),
			State:        "a repository declaring its deployments",
			OperationID:  "getBlob",
			Variant:      "found",
			Client:       "internal/peers.GitHostBlobs.ReadAt",
			ReadsHeaders: []string{peers.CommitSHAHeader},
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				client := &peers.GitHostBlobs{BaseURL: base, Client: http.DefaultClient}
				blob, err := client.ReadAt(ctx, op.Params["projectId"], op.Params["repoName"], op.Params["rev"], op.Params["path"])
				if err != nil {
					return err
				}
				if blob == nil {
					return fmt.Errorf("expected blob, got nil")
				}
				return nil
			},
		},
		contracts.GoldenRow{
			Trigger:     contracts.OnEvent("SoftwareRelease"),
			State:       "a repository declaring no deployments",
			OperationID: "getBlob",
			Variant:     "missing",
			Client:      "internal/peers.GitHostBlobs.ReadAt",
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				client := &peers.GitHostBlobs{BaseURL: base, Client: http.DefaultClient}
				blob, err := client.ReadAt(ctx, op.Params["projectId"], op.Params["repoName"], op.Params["rev"], op.Params["path"])
				if err != nil {
					return err
				}
				if blob != nil {
					return fmt.Errorf("expected nil blob for 404, got %+v", blob)
				}
				return nil
			},
		},
	)

	projectsPact := projectsGM.Pact(t, "qits-observability-goservice", nil,
		contracts.GoldenRow{
			Trigger:     contracts.OnSchedule("the metric rule issue pass"),
			State:       "a released request whose deploy is held for a ticket",
			OperationID: "createWork",
			Client:      "internal/peers.ProjectsIssueDoors.OpenWithRelated",
			Consumes:    []string{"qualifiedId"},
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				var req struct {
					Title       string `json:"title"`
					Description string `json:"description"`
				}
				if err := json.Unmarshal(op.Body, &req); err != nil {
					return err
				}
				doors := &peers.ProjectsIssueDoors{BaseURL: base + "/projects/api", Client: http.DefaultClient}
				qid, err := doors.OpenWithRelated(ctx, op.Params["projectId"], req.Title, req.Description, op.Params["qualifiedId"])
				if err != nil {
					return err
				}
				if qid == "" {
					return fmt.Errorf("expected qualifiedId")
				}
				return nil
			},
		},
		contracts.GoldenRow{
			Trigger:     contracts.OnSchedule("the metric rule issue pass"),
			State:       "a ticket with a comment",
			OperationID: "addWorkComment",
			Client:      "internal/peers.ProjectsIssueDoors.Comment",
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				var req struct {
					Body string `json:"body"`
				}
				if err := json.Unmarshal(op.Body, &req); err != nil {
					return err
				}
				doors := &peers.ProjectsIssueDoors{BaseURL: base + "/projects/api", Client: http.DefaultClient}
				ok, err := doors.Comment(ctx, op.Params["qualifiedId"], req.Body)
				if err != nil {
					return err
				}
				if !ok {
					return fmt.Errorf("expected comment 200")
				}
				return nil
			},
		},
		contracts.GoldenRow{
			Trigger:     contracts.OnSchedule("the metric rule issue pass"),
			State:       "a project with an open issue",
			OperationID: "setWorkStatus",
			Client:      "internal/peers.ProjectsIssueDoors.Resolve",
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				var req struct {
					Reason string `json:"reason"`
				}
				if err := json.Unmarshal(op.Body, &req); err != nil {
					return err
				}
				doors := &peers.ProjectsIssueDoors{BaseURL: base + "/projects/api", Client: http.DefaultClient}
				ok, err := doors.Resolve(ctx, op.Params["qualifiedId"], req.Reason)
				if err != nil {
					return err
				}
				if !ok {
					return fmt.Errorf("expected resolve 200")
				}
				return nil
			},
		},
	)

	return contracts.Merge(t,
		contracts.IdpPact(t, idpgoldenmasters.FS, contracts.IdpCalls{
			Discover:          auth.PactDiscover,
			JWKS:              auth.PactJWKS,
			Mint:              auth.PactMint,
			Grant:             auth.PactGrant,
			IntrospectToken:   auth.PactIntrospectToken,
			IntrospectSession: auth.PactIntrospectSession,
		}),
		contracts.CertificatesPact(t, certificatesgoldenmasters.FS, contracts.CertificatesCalls{
			Fetch: tlscert.PactFetch,
		}),
		contracts.EventsPact(t, eventsgoldenmasters.FS, contracts.EventsCalls{
			Publish:  eventstream.PactPublish,
			Body:     eventstream.PactEventBody,
			Newest:   eventstream.PactNewest,
			After:    eventstream.PactAfter,
			PageSize: eventstream.PactPageSize,
			Listeners: []contracts.CatchUpListener{
				{ConsumerID: bus.ConsumerRuleReleases, Names: []string{"SoftwareRelease"}, ReplayFromEpoch: true},
				{ConsumerID: bus.ConsumerCertificates, Names: []string{tlscert.EventIssued, tlscert.EventExpiring}},
			},
		}),
		githostPact,
		projectsPact,
	)
}

func TestOwnPacts(t *testing.T) {
	for _, p := range ownPacts(t) {
		p.Run(t)
	}
}

func TestEveryCallHasAPact(t *testing.T) {
	contracts.Guard(t, contracts.GuardOptions{
		Pacts: ownPacts(t),
		Excluded: map[string]string{
			"internal/telemetry.OtelForwarder.Forward": "Fire-and-forget OTLP protobuf/JSON tee to parent observability collector (wire protocol, not a REST API; excluded in legacy Java via @RawHttpClient)",
			"internal/sourcemap.DocsSource.Fetch":      "Static @sourcemaps/<app>/-/<version>/<file>.map artifact read from docs store (not a REST contract API)",
			"internal/sourcemap.DocsSource.Versions":   "Static @sourcemaps/<app> published versions index read from docs store (not a REST contract API)",
		},
	})
}
