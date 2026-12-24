package server_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/golang-jwt/jwt/v5"

	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-observability-goservice/internal/server"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

// readRoutes are the guarded GETs of the read surface.
var readRoutes = []string{
	queryBase + "/store",
	queryBase + "/sources",
	queryBase + "/errors?source=x",
	queryBase + "/traces",
	queryBase + "/traces/" + traceIDA,
	queryBase + "/slow-spans?source=x",
	queryBase + "/logs",
	queryBase + "/metrics?source=x",
	queryBase + "/metrics/series?source=x&name=jvm.memory.used",
	issuesBase,
	rulesBase,
	"/observability/api/memory",
}

// streamStatus dials the live stream and answers the HTTP status of the
// upgrade: 101 when it was accepted, the refusal otherwise.
func streamStatus(t *testing.T, base string, hdr http.Header) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, resp, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(base, "http")+"/observability/stream", &websocket.DialOptions{HTTPHeader: hdr})
	if err == nil {
		defer conn.CloseNow()
		return resp.StatusCode
	}
	if resp == nil {
		t.Fatalf("dial: %v", err)
	}
	return resp.StatusCode
}

func bearerHeader(token string) http.Header {
	return http.Header{"Authorization": []string{"Bearer " + token}}
}

// Ported from AgentReadAccessTest and DeskAdminParityTest: qits:agent,
// qits:admin-agent and qits:desk-admin each read every route and open the
// live stream; a role outside the boundary is refused on both; qits:system
// passes every door; dismissing is for people and the desk, not for agents.
func TestReadAccessByRole(t *testing.T) {
	env := testkit.Start(t)
	for _, role := range []string{"qits:admin", "qits:agent", "qits:admin-agent", "qits:desk-admin", "qits:system"} {
		t.Run(role, func(t *testing.T) {
			token := env.Idp.Mint(t, "dyn-"+role, role)
			c := as(t, env.URL, token)
			for _, p := range readRoutes {
				c.status(p, http.StatusOK)
			}
			eq(t, "stream", streamStatus(t, env.URL, bearerHeader(token)), http.StatusSwitchingProtocols)
			// The dismiss door answers 404 for an unknown issue, which is past the role check.
			want := http.StatusNotFound
			if role == "qits:agent" {
				want = http.StatusForbidden
			}
			eq(t, "dismiss", c.post(issuesBase+"/0123456789abcdef0123456789abcdef/dismiss", "", nil).status, want)
		})
	}
	t.Run("a role outside the boundary is refused", func(t *testing.T) {
		token := env.Idp.Mint(t, "dyn-workspace-agent", "qits:reader")
		c := as(t, env.URL, token)
		for _, p := range readRoutes {
			c.status(p, http.StatusForbidden)
		}
		eq(t, "dismiss", c.post(issuesBase+"/0123456789abcdef0123456789abcdef/dismiss", "", nil).status, http.StatusForbidden)
		eq(t, "stream", streamStatus(t, env.URL, bearerHeader(token)), http.StatusForbidden)
	})
	t.Run("nobody is challenged on every guarded door and served the probes", func(t *testing.T) {
		c := anon(t, env.URL)
		for _, p := range readRoutes {
			r := c.status(p, http.StatusUnauthorized)
			mustContain(t, "challenge", r.header.Get("WWW-Authenticate"), "Bearer")
		}
		eq(t, "search", c.post(queryBase+"/records/search", "application/json", []byte(`{"subscribe":[]}`)).status, http.StatusUnauthorized)
		eq(t, "dismiss", c.post(issuesBase+"/0123456789abcdef0123456789abcdef/dismiss", "", nil).status, http.StatusUnauthorized)
		eq(t, "stream", streamStatus(t, env.URL, nil), http.StatusUnauthorized)
		for _, signal := range []string{"traces", "logs", "metrics"} {
			r := c.post(ingestBase+signal, protobufCT, nil)
			eq(t, signal, r.status, http.StatusUnauthorized)
			mustContain(t, "challenge", r.header.Get("WWW-Authenticate"), "Bearer")
		}
		c.status("/observability/q/health/live", http.StatusOK)
		c.status("/observability/q/openapi", http.StatusOK)
	})
}

// jwksIdp is a fake qits-idp whose issuer and signing key a test controls, and
// which counts its JWKS fetches.
type jwksIdp struct {
	url     string
	key     *rsa.PrivateKey
	fetches atomic.Int64
}

func newJwksIdp(t *testing.T) *jwksIdp {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	i := &jwksIdp{key: key}
	mux := http.NewServeMux()
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	i.url = srv.URL + "/idp"
	mux.HandleFunc("GET /idp/.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"issuer": i.url, "jwks_uri": i.url + "/jwks"})
	})
	mux.HandleFunc("GET /idp/jwks", func(w http.ResponseWriter, _ *http.Request) {
		i.fetches.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]string{{
			"kty": "RSA", "kid": "k1", "use": "sig",
			"n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
			"e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
		}}})
	})
	return i
}

type tokenOpt func(jwt.MapClaims, *rsa.PrivateKey) *rsa.PrivateKey

func issuer(iss string) tokenOpt {
	return func(c jwt.MapClaims, k *rsa.PrivateKey) *rsa.PrivateKey { c["iss"] = iss; return k }
}

func audience(aud string) tokenOpt {
	return func(c jwt.MapClaims, k *rsa.PrivateKey) *rsa.PrivateKey { c["aud"] = aud; return k }
}

func signedBy(other *rsa.PrivateKey) tokenOpt {
	return func(_ jwt.MapClaims, _ *rsa.PrivateKey) *rsa.PrivateKey { return other }
}

func expired() tokenOpt {
	return func(c jwt.MapClaims, k *rsa.PrivateKey) *rsa.PrivateKey {
		c["exp"] = time.Now().Add(-time.Hour).Unix()
		return k
	}
}

func (i *jwksIdp) mint(t *testing.T, sub string, roles []string, opts ...tokenOpt) string {
	t.Helper()
	c := jwt.MapClaims{
		"iss": i.url, "aud": auth.Audience, "sub": sub,
		"exp": time.Now().Add(time.Hour).Unix(), "iat": time.Now().Unix(), "groups": roles,
	}
	key := i.key
	for _, o := range opts {
		key = o(c, key)
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, c)
	tok.Header["kid"] = "k1"
	s, err := tok.SignedString(key)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// Ported from security/BearerAuthTest and security/BearerJwksTest (their
// refusal paths): a token is the identity only when this platform's idp signed
// it, for this platform, and it has not expired; forwarded identity headers
// count for nothing; the keys are fetched once, by the first bearer, and never
// by a refusal that carries no bearer.
func TestBearerTokens(t *testing.T) {
	env := testkit.Start(t)
	idp := newJwksIdp(t)
	d := depsOf(env)
	d.Auth = &auth.Validator{IdpURL: idp.url}
	base := serve(t, d)
	store := queryBase + "/store"
	stranger, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}

	// Order matters here, as in BearerJwksTest: nothing has fetched the keys yet.
	for _, signal := range []string{"traces", "logs", "metrics"} {
		eq(t, "anonymous "+signal, anon(t, base).post(ingestBase+signal, protobufCT, []byte{}).status, http.StatusUnauthorized)
	}
	anon(t, base).status(store, http.StatusUnauthorized)
	eq(t, "fetches before any bearer", idp.fetches.Load(), 0)

	admin := idp.mint(t, "cli-user", []string{"qits:admin"})
	as(t, base, admin).status(store, http.StatusOK)
	eq(t, "the first bearer fetches the keys", idp.fetches.Load(), 1)
	for range 3 {
		as(t, base, admin).status(store, http.StatusOK)
	}
	eq(t, "later bearers use the cached key", idp.fetches.Load(), 1)

	for name, tc := range map[string]struct {
		token string
		want  int
	}{
		"a desk-admin token reads":            {idp.mint(t, "desk", []string{"qits:desk-admin"}), http.StatusOK},
		"a machine token reads":               {idp.mint(t, "qits-peer", []string{"qits:system"}), http.StatusOK},
		"a token without the role is refused": {idp.mint(t, "reader", []string{"qits:reader"}), http.StatusForbidden},
		"a foreign issuer is unauthorized":    {idp.mint(t, "x", []string{"qits:admin"}, issuer("http://elsewhere:8080/idp")), http.StatusUnauthorized},
		"another platform is unauthorized":    {idp.mint(t, "x", []string{"qits:admin"}, audience("some-other-platform")), http.StatusUnauthorized},
		"an untrusted signer is unauthorized": {idp.mint(t, "x", []string{"qits:admin"}, signedBy(stranger)), http.StatusUnauthorized},
		"an expired token is unauthorized":    {idp.mint(t, "x", []string{"qits:admin"}, expired()), http.StatusUnauthorized},
		"something that is no JWT is refused": {"not-a-jwt", http.StatusUnauthorized},
	} {
		t.Run(name, func(t *testing.T) {
			as(t, base, tc.token).status(store, tc.want)
			stream := tc.want
			if stream == http.StatusOK {
				stream = http.StatusSwitchingProtocols
			}
			eq(t, "stream", streamStatus(t, base, bearerHeader(tc.token)), stream)
		})
	}

	t.Run("forwarded identity headers are ignored", func(t *testing.T) {
		fwd := map[string]string{"X-Qits-User": "alice", "X-Qits-Roles": "qits:admin"}
		eq(t, "store", anon(t, base).do(http.MethodGet, store, "", nil, fwd).status, http.StatusUnauthorized)
		eq(t, "stream", streamStatus(t, base, http.Header{"X-Qits-User": {"alice"}, "X-Qits-Roles": {"qits:admin"}}), http.StatusUnauthorized)
	})

	t.Run("a scheme other than Bearer is no credential", func(t *testing.T) {
		c := client{t: t, base: base, auth: "Basic " + base64.StdEncoding.EncodeToString([]byte("oauth2:"+admin))}
		c.status(store, http.StatusUnauthorized)
	})

	t.Run("an idp out of reach is a 503, never a 401", func(t *testing.T) {
		dead := httptest.NewServer(http.NotFoundHandler())
		dead.Close()
		d := depsOf(env)
		d.Auth = &auth.Validator{IdpURL: dead.URL + "/idp", Client: &http.Client{Timeout: time.Second}}
		as(t, serve(t, d), admin).status(store, http.StatusServiceUnavailable)
	})
}

// Ported from stories/refusals/OneDoorEachIT: three callers ask for the source
// listing and get three answers, and the exporter
// is served on the same process and the same port, its batch really stored.
func TestOneDoorEach(t *testing.T) {
	const (
		trace  = "cc33cc33cc33cc33cc33cc33cc33cc33"
		spanID = "cc33cc33cc33cc33"
	)
	env := testkit.Start(t)
	up := newUpstream(t)
	d := depsOf(env)
	d.Forwarder = telemetry.NewOtelForwarder(up.url, nil)
	base := serve(t, d)
	sources := queryBase + "/sources"

	anon(t, base).status(sources, http.StatusUnauthorized)
	as(t, base, env.Idp.Mint(t, "ungranted", "qits:reader")).status(sources, http.StatusForbidden)
	operator := as(t, base, env.Idp.Mint(t, "operator", "qits:admin"))
	operator.status(sources, http.StatusOK)
	eq(t, "nothing forwarded for the refusals", up.count("/v1/traces"), 0)

	svc(t, env, base, "uf-open-door-service").ingest("traces", pb(okTraceRequest("uf-open-door-service", "", "", trace, spanID)))
	eq(t, "forward", up.await(t).status, http.StatusOK)
	v := operator.ok(queryBase + "/traces/" + trace + "?source=_service/uf-open-door-service")
	eq(t, "spans", size(v, "trace", "spans"), 1)
	eq(t, "spanId", at(v, "trace", "spans", 0, "spanId"), spanID)
	eq(t, "source spans", at(find(operator.ok(sources), "key", "_service/uf-open-door-service", "sources"), "spans"), 1)
	eq(t, "one export, one forward", up.count("/v1/traces"), 1)
}

// Ported from DeskAdminParityTest's ArchUnit rule: every role set that admits
// qits:admin-agent also admits qits:desk-admin, and the refusal set is empty.
func TestDeskAdminParity(t *testing.T) {
	has := func(set []string, role string) bool {
		for _, r := range set {
			if r == role {
				return true
			}
		}
		return false
	}
	for name, set := range map[string][]string{"read": server.ReadRoles, "dismiss": server.DismissRoles, "memory": server.MemoryReadRoles} {
		if has(set, "qits:admin-agent") != has(set, "qits:desk-admin") {
			t.Fatalf("%s roles %v: qits:desk-admin must be admitted wherever qits:admin-agent is", name, set)
		}
	}
	if has(server.DismissRoles, "qits:agent") || !has(server.ReadRoles, "qits:agent") || !has(server.MemoryReadRoles, "qits:system") {
		t.Fatalf("role sets drifted: read %v dismiss %v memory %v", server.ReadRoles, server.DismissRoles, server.MemoryReadRoles)
	}
}
