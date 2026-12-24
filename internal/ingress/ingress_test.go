package ingress_test

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-observability-goservice/internal/ingress"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

const (
	domain = "example.test"
	api    = "/observability/api/telemetry/store"
)

// app stands in for the service's own mux: it answers 200 on every path and
// says what reached it, so a test sees exactly what the wrap let through.
var app = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"path":          r.URL.Path,
		"authorization": r.Header.Get("Authorization"),
		"user":          r.Header.Get("X-Qits-User"),
		"claims":        auth.ClaimsFrom(r.Context()) != nil,
	})
})

type answer struct {
	status int
	header http.Header
	body   map[string]any
}

func send(t *testing.T, h http.Handler, method, path string, hdr map[string]string) answer {
	t.Helper()
	srv := httptest.NewServer(h)
	defer srv.Close()
	req, err := http.NewRequest(method, srv.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/x-protobuf")
	}
	for k, v := range hdr {
		if k == "Host" {
			req.Host = v
			continue
		}
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var body map[string]any
	_ = json.Unmarshal(raw, &body)
	return answer{status: resp.StatusCode, header: resp.Header, body: body}
}

func want(t *testing.T, what string, got, expected int) {
	t.Helper()
	if got != expected {
		t.Fatalf("%s: want %d, got %d", what, expected, got)
	}
}

// Ported from EdgeModeTest: behind the platform edge nothing of direct ingress
// is on — Wrap with no gate and no CORS hands the service's own handler back,
// and an anonymous call answers exactly as the handler would.
func TestEdgeMode(t *testing.T) {
	h := ingress.Wrap(app, ingress.Options{})
	for _, p := range []string{"/observability/q/health/live", "/observability/q/openapi", api} {
		a := send(t, h, http.MethodGet, p, nil)
		want(t, p, a.status, http.StatusOK)
		if a.body["path"] != p {
			t.Fatalf("%s reached the handler as %v", p, a.body["path"])
		}
	}
	want(t, "ingest", send(t, h, http.MethodPost, "/observability/api/otel/v1/logs", nil).status, http.StatusOK)

	// No CORS rules either: a cross-origin call is not answered with any.
	a := send(t, h, http.MethodGet, api, map[string]string{"Origin": "https://qits." + domain})
	if a.header.Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("edge mode answered CORS: %v", a.header)
	}
	// And forwarded identity headers are the handler's business, untouched.
	a = send(t, h, http.MethodGet, api, map[string]string{"X-Qits-User": "alice"})
	if a.body["user"] != "alice" {
		t.Fatalf("edge mode altered the request: %v", a.body)
	}

	// Declared, but acting only while the gate is on.
	if !slices.Equal(ingress.AnonymousPaths, []string{"/observability/api/otel/v1"}) {
		t.Fatalf("anonymous paths: %v", ingress.AnonymousPaths)
	}
	if !slices.Equal(ingress.HealthPaths, []string{
		"/observability/q/health", "/observability/q/health/live", "/observability/q/health/ready", "/observability/q/health/started",
	}) {
		t.Fatalf("health paths: %v", ingress.HealthPaths)
	}
}

// Ported from DirectIngressTest, the parts Wrap owns: with the credential gate
// on, an anonymous call is challenged, the deployer's probes and OTLP ingest
// stay open, a platform bearer and an introspected qits_tok_ reach the API,
// and the landing page's preflight is answered before any credential check.
func TestDirectIngress(t *testing.T) {
	idp := testkit.NewIdp(t)
	jwt := idp.Mint(t, "operator", "qits:admin")

	// A stand-in for idp's token introspection, answering for one token only.
	introspect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Token string `json:"token"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if r.URL.Path != "/idp/api/tokens/introspect" {
			http.NotFound(w, r)
			return
		}
		if req.Token != "qits_tok_from-qits-observe" {
			http.Error(w, `{"error":"not_found"}`, http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"accessToken": jwt, "expiresIn": 300})
	}))
	t.Cleanup(introspect.Close)

	gate := func() *auth.Normalizer {
		return &auth.Normalizer{
			Validator: idp.Validator(),
			IdpURL:    introspect.URL + "/idp",
			Client:    &auth.ClientCredentials{ClientID: "dev-qits-observability", ClientSecret: "observability-secret"},
			Domain:    domain,
			// Whatever a caller set is replaced by the service's own lists.
			AnonymousPaths: []string{"/observability/api"},
			HealthPaths:    []string{api},
		}
	}

	t.Run("Wrap installs the service's own anonymous and health paths", func(t *testing.T) {
		g := gate()
		ingress.Wrap(app, ingress.Options{Gate: g})
		if !slices.Equal(g.AnonymousPaths, ingress.AnonymousPaths) || !slices.Equal(g.HealthPaths, ingress.HealthPaths) {
			t.Fatalf("gate paths: anonymous %v health %v", g.AnonymousPaths, g.HealthPaths)
		}
		g.AnonymousPaths[0] = "/elsewhere"
		if ingress.AnonymousPaths[0] != "/observability/api/otel/v1" {
			t.Fatal("Wrap handed the gate the package's own slice")
		}
	})

	for _, withCORS := range []bool{false, true} {
		name := "gate only"
		if withCORS {
			name = "gate and CORS"
		}
		t.Run(name, func(t *testing.T) {
			h := ingress.Wrap(app, ingress.Options{Gate: gate(), CORS: withCORS, Domain: domain})

			a := send(t, h, http.MethodGet, api, map[string]string{"Host": "observability.qits." + domain})
			want(t, "anonymous API", a.status, http.StatusUnauthorized)
			challenges := a.header.Values("WWW-Authenticate")
			if len(challenges) != 2 || !strings.HasPrefix(challenges[0], "Bearer ") || challenges[1] != `Basic realm="observability.qits.`+domain+`"` {
				t.Fatalf("challenges: %v", challenges)
			}

			for _, signal := range []string{"traces", "logs", "metrics"} {
				a := send(t, h, http.MethodPost, "/observability/api/otel/v1/"+signal, nil)
				want(t, "anonymous "+signal, a.status, http.StatusOK)
			}
			for _, p := range ingress.HealthPaths {
				want(t, p, send(t, h, http.MethodGet, p, nil).status, http.StatusOK)
			}
			for _, p := range []string{
				"/observability/q/metrics",
				"/observability/q/openapi",
				"/observability/q/health/live/more",
				"/observability/api/otel/v1/../../telemetry/store",
				"/observability/api/otel/v1%2F..%2F..%2Ftelemetry/store",
				"/observability/api/otel",
			} {
				want(t, "refused "+p, send(t, h, http.MethodGet, p, nil).status, http.StatusUnauthorized)
			}

			a = send(t, h, http.MethodGet, api, map[string]string{"Authorization": "Bearer " + jwt})
			want(t, "platform bearer", a.status, http.StatusOK)
			if a.body["claims"] != true || a.body["authorization"] != "Bearer "+jwt {
				t.Fatalf("the bearer did not reach the handler as the identity: %v", a.body)
			}
			// A presented credential is checked even on an anonymous path.
			want(t, "bad bearer on ingest", send(t, h, http.MethodPost, "/observability/api/otel/v1/logs", map[string]string{"Authorization": "Bearer nope"}).status, http.StatusUnauthorized)

			basic := "Basic " + base64.StdEncoding.EncodeToString([]byte("token:qits_tok_from-qits-observe"))
			a = send(t, h, http.MethodGet, api, map[string]string{"Authorization": basic})
			want(t, "introspected token", a.status, http.StatusOK)
			if a.body["authorization"] != "Bearer "+jwt {
				t.Fatalf("the token was not normalised to its JWT: %v", a.body)
			}
			unknown := "Basic " + base64.StdEncoding.EncodeToString([]byte("token:qits_tok_revoked"))
			want(t, "refused token", send(t, h, http.MethodGet, api, map[string]string{"Authorization": unknown}).status, http.StatusUnauthorized)

			// Forwarded identity headers are dropped for anyone but qits:system.
			a = send(t, h, http.MethodGet, api, map[string]string{"Authorization": "Bearer " + jwt, "X-Qits-User": "mallory"})
			if a.body["user"] != "" {
				t.Fatalf("an X-Qits-* header survived the gate: %v", a.body)
			}

			preflight := map[string]string{
				"Origin":                         "https://qits." + domain,
				"Access-Control-Request-Method":  "GET",
				"Access-Control-Request-Headers": "authorization",
			}
			a = send(t, h, http.MethodOptions, api, preflight)
			if !withCORS {
				want(t, "preflight without CORS", a.status, http.StatusUnauthorized)
				if a.header.Get("Access-Control-Allow-Origin") != "" {
					t.Fatalf("CORS answered while off: %v", a.header)
				}
				return
			}
			want(t, "preflight", a.status, http.StatusNoContent)
			if a.header.Get("Access-Control-Allow-Origin") != "https://qits."+domain ||
				!strings.Contains(strings.ToLower(a.header.Get("Access-Control-Allow-Headers")), "authorization") {
				t.Fatalf("preflight headers: %v", a.header)
			}
			a = send(t, h, http.MethodGet, api, map[string]string{"Authorization": "Bearer " + jwt, "Origin": "https://qits." + domain})
			if a.header.Get("Access-Control-Allow-Origin") != "https://qits."+domain || a.header.Get("Access-Control-Allow-Credentials") != "true" {
				t.Fatalf("a platform page's call: %v", a.header)
			}
			a = send(t, h, http.MethodGet, api, map[string]string{"Authorization": "Bearer " + jwt, "Origin": "https://evil.example"})
			want(t, "foreign origin still served", a.status, http.StatusOK)
			if a.header.Get("Access-Control-Allow-Origin") != "" {
				t.Fatalf("a foreign origin was admitted: %v", a.header)
			}
		})
	}

	t.Run("a token for another audience is refused", func(t *testing.T) {
		g := gate()
		g.Validator = &auth.Validator{IdpURL: idp.URL, Audience: "dev-qits-ci"}
		h := ingress.Wrap(app, ingress.Options{Gate: g})
		want(t, "other audience", send(t, h, http.MethodGet, api, map[string]string{"Authorization": "Bearer " + jwt}).status, http.StatusUnauthorized)
	})

	t.Run("CORS alone answers browsers without a gate", func(t *testing.T) {
		h := ingress.Wrap(app, ingress.Options{CORS: true, Domain: domain})
		a := send(t, h, http.MethodOptions, api, map[string]string{
			"Origin": "http://localhost:4200", "Access-Control-Request-Method": "GET",
		})
		want(t, "loopback preflight", a.status, http.StatusNoContent)
		if a.header.Get("Access-Control-Allow-Origin") != "http://localhost:4200" || a.header.Get("Access-Control-Allow-Credentials") != "" {
			t.Fatalf("a loopback page is echoed without credentials: %v", a.header)
		}
		want(t, "anonymous API reaches the handler", send(t, h, http.MethodGet, api, nil).status, http.StatusOK)
	})
}
