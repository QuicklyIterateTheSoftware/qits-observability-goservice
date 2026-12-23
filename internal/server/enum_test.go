package server_test

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-observability-goservice/internal/issues"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

// The database hands a state over as a plain string. One that docs/openapi.yml
// does not name must not reach a caller (qits-4859).
func TestAStateTheDocumentLacksIsNotAnswered(t *testing.T) {
	env := testkit.Start(t)
	ctx, now := context.Background(), time.Now()
	const fingerprint = "0123456789abcdef0123456789abcdef"
	if _, err := env.IssueStore.Apply(ctx, []issues.Delta{{Fingerprint: fingerprint, ServiceName: "x", Message: "x",
		FirstSeen: now, LastSeen: now, Occurrences: 1}}, now); err != nil {
		t.Fatal(err)
	}
	if _, err := env.Pool.Exec(ctx, "UPDATE error_issue SET state = 'SNOOZED'"); err != nil {
		t.Fatal(err)
	}
	r := as(t, env.URL, env.Idp.Mint(t, "operator", "qits:admin")).get("/observability/api/error-issues/" + fingerprint)
	if r.status != http.StatusInternalServerError || strings.Contains(string(r.raw), "SNOOZED") {
		t.Errorf("an issue in the unknown state SNOOZED answered %d %s, want a 500 without it", r.status, r.raw)
	}
}
