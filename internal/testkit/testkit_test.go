package testkit_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-observability-goservice/internal/apigen"
	"qits.wohlben.eu/qits-observability-goservice/internal/issues"
	"qits.wohlben.eu/qits-observability-goservice/internal/memory"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

func TestMain(m *testing.M) { testkit.Main(m) }

// Two OpenDB calls are two migrated, isolated databases.
func TestOpenDBGivesIsolatedMigratedDatabases(t *testing.T) {
	ctx := context.Background()
	a, b := testkit.OpenDB(t), testkit.OpenDB(t)
	var nameA, nameB string
	if err := a.QueryRow(ctx, "SELECT current_database()").Scan(&nameA); err != nil {
		t.Fatal(err)
	}
	if err := b.QueryRow(ctx, "SELECT current_database()").Scan(&nameB); err != nil {
		t.Fatal(err)
	}
	if nameA == nameB {
		t.Fatalf("both pools on %s", nameA)
	}
	if _, err := a.Exec(ctx, "CREATE TABLE only_in_a (x int)"); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := b.QueryRow(ctx, "SELECT count(*) FROM pg_tables WHERE tablename = 'only_in_a'").Scan(&n); err != nil || n != 0 {
		t.Fatalf("a table made in a must not show in b: %d %v", n, err)
	}
	if err := b.QueryRow(ctx, "SELECT count(*) FROM error_issue").Scan(&n); err != nil || n != 0 {
		t.Fatalf("migrated schema expected in b: %d %v", n, err)
	}
}

func TestIdpServesDiscoveryAndJWKSAndMintsValidTokens(t *testing.T) {
	idp := testkit.NewIdp(t)

	var disc map[string]string
	res, err := http.Get(idp.URL + "/.well-known/openid-configuration")
	if err != nil {
		t.Fatal(err)
	}
	_ = json.NewDecoder(res.Body).Decode(&disc)
	res.Body.Close()
	if disc["issuer"] != idp.URL || disc["jwks_uri"] != idp.URL+"/jwks" {
		t.Fatalf("discovery = %v", disc)
	}

	var jwks struct {
		Keys []map[string]string `json:"keys"`
	}
	res, err = http.Get(disc["jwks_uri"])
	if err != nil {
		t.Fatal(err)
	}
	_ = json.NewDecoder(res.Body).Decode(&jwks)
	res.Body.Close()
	if len(jwks.Keys) != 1 || jwks.Keys[0]["kid"] != "k1" || jwks.Keys[0]["kty"] != "RSA" || jwks.Keys[0]["n"] == "" {
		t.Fatalf("jwks = %+v", jwks)
	}

	claims, err := idp.Validator().Validate(context.Background(), idp.Mint(t, "alice", "qits:admin", "qits:system"))
	if err != nil {
		t.Fatal(err)
	}
	if claims.Subject != "alice" || len(claims.Groups) != 2 || claims.Groups[0] != "qits:admin" {
		t.Fatalf("claims = %+v", claims)
	}
	if _, err := testkit.NewIdp(t).Validator().Validate(context.Background(), idp.Mint(t, "bob")); err == nil {
		t.Fatal("another IdP's token must not validate")
	}
}

func TestClockFixesAndReleases(t *testing.T) {
	var c testkit.Clock
	if d := time.Since(c.Now()); d < 0 || d > time.Minute || c.Now().Location() != time.UTC {
		t.Fatalf("an unfixed clock is the wall clock in UTC: %v", c.Now())
	}
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.FixedZone("x", 3600))
	c.FixAt(at)
	if !c.Now().Equal(at) || c.Now().Location() != time.UTC {
		t.Fatalf("fixed = %v", c.Now())
	}
	c.Release()
	if time.Since(c.Now()) > time.Minute {
		t.Fatal("released clock must follow the wall clock")
	}
}

// Start wires the whole server; Reset empties every table it fills.
func TestStartAndReset(t *testing.T) {
	ctx := context.Background()
	env := testkit.Start(t)
	if env.URL == "" || env.Server == nil || env.Pool == nil || env.Idp == nil || env.Clock == nil {
		t.Fatalf("env = %+v", env)
	}
	at := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	env.Clock.FixAt(at)

	res, err := http.Get(env.URL + "/observability/q/health/started")
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("started = %d", res.StatusCode)
	}
	for tok, want := range map[string]int{"": http.StatusUnauthorized, env.Idp.Mint(t, "alice", "qits:admin"): http.StatusOK} {
		req, _ := http.NewRequest(http.MethodGet, env.URL+"/observability/api/error-issues", nil)
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != want {
			t.Fatalf("error-issues with token %v = %d, want %d", tok != "", res.StatusCode, want)
		}
	}

	if _, err := env.IssueStore.Apply(ctx, []issues.Delta{{
		Fingerprint: "a0000000000000000000000000000001", ServiceName: "s", Message: "m",
		FirstSeen: at, LastSeen: at, Occurrences: 1, Hourly: map[time.Time]int64{at: 1},
	}}, at); err != nil {
		t.Fatal(err)
	}
	if err := env.Memory.Put(ctx, memory.Key{Service: "s", Container: "c", Day: at}, memory.Day{}); err != nil {
		t.Fatal(err)
	}

	env.Reset(t)
	if page, _ := env.IssueStore.List(ctx, apigen.ErrorIssueState{}, nil, 10); page.Total != 0 {
		t.Fatalf("issues after Reset: %+v", page)
	}
	if rep, _ := env.Memory.Report(ctx, 1, ""); len(rep.Services) != 0 {
		t.Fatalf("memory after Reset: %+v", rep)
	}
	if rules, _ := env.Rules.List(ctx, nil, nil, apigen.MetricRuleState{}); len(rules) != 0 {
		t.Fatalf("rules after Reset: %+v", rules)
	}
}

// fatalTB records the first Fatalf and stops the caller, as testing.T does.
type fatalTB struct {
	testing.TB
	msg string
}

type stopped struct{}

func (f *fatalTB) Fatalf(format string, args ...any) {
	f.msg = fmt.Sprintf(format, args...)
	panic(stopped{})
}

func resetFailure(t *testing.T, env *testkit.Env) string {
	t.Helper()
	tb := &fatalTB{TB: t}
	func() {
		defer func() {
			if r := recover(); r != nil {
				if _, ok := r.(stopped); !ok {
					panic(r)
				}
			}
		}()
		env.Reset(tb)
	}()
	return tb.msg
}

// Reset fails the test, naming the table it could not clear.
func TestResetReportsWhatItCouldNotClear(t *testing.T) {
	ctx := context.Background()
	env := testkit.Start(t)
	for table, want := range map[string]string{
		"error_issue":        "clear error issues",
		"metric_rule_source": "clear metric rules",
		"memory_daily":       "clear the memory table",
	} {
		if _, err := env.Pool.Exec(ctx, "ALTER TABLE "+table+" RENAME TO "+table+"_gone"); err != nil {
			t.Fatal(err)
		}
		if msg := resetFailure(t, env); !strings.Contains(msg, want) {
			t.Errorf("with %s gone: %q, want %q", table, msg, want)
		}
		if _, err := env.Pool.Exec(ctx, "ALTER TABLE "+table+"_gone RENAME TO "+table); err != nil {
			t.Fatal(err)
		}
	}
	if msg := resetFailure(t, env); msg != "" {
		t.Fatalf("a healthy Reset failed: %s", msg)
	}
	env.Pool.Close()
	if msg := resetFailure(t, env); !strings.Contains(msg, "clear ring") {
		t.Fatalf("with the pool closed: %q", msg)
	}
}
