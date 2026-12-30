package contracts_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/pact-foundation/pact-go/v2/models"
	"github.com/pact-foundation/pact-go/v2/provider"

	certificatesgoldenmasters "qits.wohlben.eu/qits-certificates-golden-masters"
	eventsgoldenmasters "qits.wohlben.eu/qits-events-golden-masters"
	"qits.wohlben.eu/qits-eventstream-golib"
	githostgoldenmasters "qits.wohlben.eu/qits-githost-golden-masters"
	idpgoldenmasters "qits.wohlben.eu/qits-idp-golden-masters"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/contracts"
	"qits.wohlben.eu/qits-integrations-golib/tlscert"
	projectsgoldenmasters "qits.wohlben.eu/qits-projects-goservice-golden-masters"

	"qits.wohlben.eu/qits-observability-goservice/internal/bus"
	nodescontrolgm "qits.wohlben.eu/qits-observability-goservice/internal/contracts/foreign/nodescontrol"
	"qits.wohlben.eu/qits-observability-goservice/internal/peers"
	"qits.wohlben.eu/qits-observability-goservice/internal/server"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

func TestMain(m *testing.M) {
	contracts.RoleFindingsFail = true
	testkit.Main(m)
}

func start(t *testing.T) (*testkit.Env, *providerStates, func(*http.Request)) {
	env := testkit.Start(t)
	bearer := env.Idp.Mint(t, "operator", "qits:admin", "qits:system")
	prepare := func(r *http.Request) {
		r.Header.Set("Authorization", "Bearer "+bearer)
	}
	return env, &providerStates{t: t, env: env}, prepare
}

// signed answers the address of env's service where every export has the token of
// its sender. Who may write is told by the token, and the state "an empty
// telemetry buffer" gives every sender the same placeholder. So each signal gets
// the token of the one whose pact sends it; a pact with another sender needs its own.
func signed(t *testing.T, env *testkit.Env) string {
	senders := map[string]string{
		"logs": env.Idp.MintWith(t, "dyn-target-runner",
			map[string]any{"context_kind": "target-runner", "context_id": "00000000-0000-4000-8000-0000000000d4"}, "qits:target-runner"),
		"metrics": env.Idp.Mint(t, "dev-qits-database-service", "qits:system"),
		"traces":  env.Idp.Mint(t, "dev-"+serviceName, "qits:system"),
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if signal, ok := strings.CutPrefix(r.URL.Path, "/observability/api/otel/v1/"); ok {
			r.Header.Set("Authorization", "Bearer "+senders[signal])
		}
		env.Server.Config.Handler.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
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

// golden is how the recorded states, operations and scenarios are replayed, for
// the recording and for the verification of a consumer's pact of an event.
//
// No operation publishes: ErrorIssueOpened, ErrorIssueRegressed and
// RuleStateChanged come from main's loops and the listeners. An event a consumer
// reads is therefore recorded by a scenario.
func golden(t *testing.T, env *testkit.Env, s *providerStates, prepare func(*http.Request)) contracts.GoldenOptions {
	return contracts.GoldenOptions{
		BaseURL: signed(t, env),
		Prepare: prepare,
		PublishedEvents: func() []contracts.PublishedEvent {
			var out []contracts.PublishedEvent
			for _, e := range env.Publisher.Take() {
				out = append(out, contracts.PublishedEvent{Name: e.Name, Payload: e.Payload})
			}
			return out
		},
		Scenarios: scenarios(t, env),
		Setup:     s.setUp,
	}
}

// TestGoldenMasters replays every provider state, recorded operation and
// scenario of golden-masters/index.json against the PostgreSQL-backed Go service.
func TestGoldenMasters(t *testing.T) {
	env, s, prepare := start(t)
	contracts.CheckGoldenMasters(t, golden(t, env, s, prepare))
}

// setUp empties the service and brings it into one state of the golden masters.
func (p *providerStates) setUp(t *testing.T, state string) map[string]any {
	setup, ok := p.handlers()[state]
	if !ok {
		t.Fatalf("no provider state %q", state)
	}
	p.t = t
	p.env.Reset(t)
	return setup()
}

// TestRoles holds the roles docs/openapi.yml names to the running service.
func TestRoles(t *testing.T) {
	env, s, _ := start(t)
	contracts.CheckRoles(t, contracts.RolesOptions{
		Golden: contracts.GoldenOptions{BaseURL: env.URL, Setup: s.setUp},
		Authorization: func(t *testing.T, roles ...string) string {
			return "Bearer " + env.Idp.Mint(t, "caller", roles...)
		},
		Exceptions: map[string]string{
			"exportTelemetry": "the subtree itself serves nothing (404); TestTheRule of internal/server asks its three routes",
		},
	})
}

// TestConsumerPacts verifies every deployed and rollback consumer pact published
// against contracts.provider (qits-observability-goservice).
func TestConsumerPacts(t *testing.T) {
	const name = "qits-observability-goservice"
	dir := os.Getenv(contracts.DeployedPactsDirEnv)
	if dir == "" {
		dir = contracts.FetchDeployedPacts(t, name)
	}
	env, s, prepare := start(t)
	replay := golden(t, env, s, prepare)
	handlers := models.StateHandlers{}
	for stateName, setup := range s.handlers() {
		setup := setup
		handlers[stateName] = func(setUp bool, _ models.ProviderState) (models.ProviderStateResponse, error) {
			if !setUp {
				return nil, nil
			}
			s.t = t
			env.Reset(t)
			return models.ProviderStateResponse(setup()), nil
		}
	}
	contracts.Verify(t, contracts.Options{
		Provider:         name,
		DeployedPactsDir: dir,
		Required:         true,
		Golden:           replay,
		Request: provider.VerifyRequest{
			ProviderBaseURL: replay.BaseURL,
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
}

func ownPacts(t *testing.T) []contracts.ConsumerPact {
	githostGM := contracts.MustReadGoldenMasters(t, githostgoldenmasters.FS, "qits-githost-goservice")
	projectsGM := contracts.MustReadGoldenMasters(t, projectsgoldenmasters.FS, "qits-projects-goservice")
	nodesGM := contracts.MustReadGoldenMasters(t, nodescontrolgm.FS, "nodes-control-goservice")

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
			Trigger:     contracts.OnOperation("listMetricRules"),
			State:       "two projects exist",
			OperationID: "listProjects",
			Client:      "internal/peers.ProjectsIssueDoors.Projects",
			Consumes:    []string{"entries[*].project.slug", "entries[*].project.name"},
			Call:        listProjects,
		},
		contracts.GoldenRow{
			Trigger:     contracts.OnOperation("listMetricRules"),
			State:       "a project exists",
			OperationID: "getProject",
			Client:      "internal/peers.ProjectsIssueDoors.ProjectSlug",
			Consumes:    []string{"project.slug"},
			Call:        projectSlug(true),
		},
		contracts.GoldenRow{
			Trigger:     contracts.OnOperation("listMetricRules"),
			State:       "no project with the given id",
			OperationID: "getProject",
			Client:      "internal/peers.ProjectsIssueDoors.ProjectSlug",
			Call:        projectSlug(false),
		},
		contracts.GoldenRow{
			Trigger:     contracts.OnOperation("getMetricRule"),
			State:       "two projects exist",
			OperationID: "listProjects",
			Client:      "internal/peers.ProjectsIssueDoors.Projects",
			Consumes:    []string{"entries[*].project.slug", "entries[*].project.name"},
			Call:        listProjects,
		},
		contracts.GoldenRow{
			Trigger:     contracts.OnOperation("getMetricRule"),
			State:       "a project exists",
			OperationID: "getProject",
			Client:      "internal/peers.ProjectsIssueDoors.ProjectSlug",
			Consumes:    []string{"project.slug"},
			Call:        projectSlug(true),
		},
		contracts.GoldenRow{
			Trigger:     contracts.OnOperation("getMetricRule"),
			State:       "no project with the given id",
			OperationID: "getProject",
			Client:      "internal/peers.ProjectsIssueDoors.ProjectSlug",
			Call:        projectSlug(false),
		},
		contracts.GoldenRow{
			Trigger:     contracts.OnCall("a delivery desk's read of telemetry"),
			State:       "a project exists",
			OperationID: "getProject",
			Client:      "internal/peers.ProjectsIssueDoors.ProjectSlug",
			Consumes:    []string{"project.slug"},
			Call:        projectSlug(true),
		},
		contracts.GoldenRow{
			Trigger:     contracts.OnCall("a delivery desk's read of telemetry"),
			State:       "no project with the given id",
			OperationID: "getProject",
			Client:      "internal/peers.ProjectsIssueDoors.ProjectSlug",
			Call:        projectSlug(false),
		},
		contracts.GoldenRow{
			Trigger:     contracts.OnCall("telemetry of a workspace whose token names no project"),
			State:       "two projects exist",
			OperationID: "listProjects",
			Client:      "internal/peers.ProjectsIssueDoors.Projects",
			Consumes:    []string{"entries[*].project.slug", "entries[*].project.id"},
			Call:        listProjects,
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

	nodesPact := nodesGM.Pact(t, "qits-observability-goservice", nil,
		contracts.GoldenRow{
			Trigger:        contracts.OnOperation("listTelemetrySources"),
			State:          "nodes, asked by an admin",
			OperationID:    "listNodes",
			Client:         "internal/peers.NodesControl.Nodes",
			RequestHeaders: map[string]string{"Authorization": "{authorization}"},
			Consumes:       []string{"$[*].id", "$[*].target"},
			AnyLength:      []string{"$"},
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				client := peers.NewNodesControl(base, bearerOf(op.Params["authorization"]), 10*time.Second)
				list, err := client.Nodes(ctx)
				if err == nil && len(list) == 0 {
					return fmt.Errorf("expected at least one node, got 0")
				}
				return err
			},
		},
	)

	own := []contracts.ConsumerPact{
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
				{ConsumerID: bus.ConsumerRepositoryRenames, Names: []string{"RepositoryRenamed"}, ReplayFromEpoch: true},
				{ConsumerID: bus.ConsumerCertificates, Names: []string{tlscert.EventIssued, tlscert.EventExpiring}},
			},
		}),
		githostPact,
		projectsPact,
		nodesPact,
	}
	// The events the three durable listeners read (qits-5245).
	return contracts.Merge(t, append(own, listenerPacts(t)...)...)
}

// bearerOf is the bearer a state names, as the service's own token.
type bearerOf string

func (b bearerOf) Token(context.Context) (string, error) {
	return strings.TrimPrefix(string(b), "Bearer "), nil
}

func listProjects(ctx context.Context, base string, _ contracts.Operation) error {
	doors := &peers.ProjectsIssueDoors{BaseURL: base + "/projects/api", Client: http.DefaultClient}
	list, err := doors.Projects(ctx)
	if err == nil && len(list) != 2 {
		return fmt.Errorf("expected two projects, got %d", len(list))
	}
	return err
}

func projectSlug(exists bool) func(context.Context, string, contracts.Operation) error {
	return func(ctx context.Context, base string, op contracts.Operation) error {
		doors := &peers.ProjectsIssueDoors{BaseURL: base + "/projects/api", Client: http.DefaultClient}
		slug, err := doors.ProjectSlug(ctx, op.Params["projectId"])
		if err == nil && (slug != "") != exists {
			return fmt.Errorf("exists %v, got the slug %q", exists, slug)
		}
		return err
	}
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
