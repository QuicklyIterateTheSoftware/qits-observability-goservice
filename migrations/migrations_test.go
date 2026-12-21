package migrations_test

import (
	"sort"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-observability-goservice/migrations"
)

func TestEmbeddedFSHoldsOrderedMigrations(t *testing.T) {
	entries, err := migrations.FS.ReadDir(".")
	if err != nil {
		t.Fatalf("read embedded fs: %v", err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	if len(names) == 0 {
		t.Fatal("no embedded migrations")
	}
	if !sort.StringsAreSorted(names) {
		t.Fatalf("embedded migrations are not in order: %v", names)
	}
	if !strings.HasPrefix(names[0], "V0001__") {
		t.Fatalf("first migration = %q, want V0001__*", names[0])
	}
	for i, n := range names {
		if !strings.HasSuffix(n, ".sql") {
			t.Errorf("%q is not a .sql file", n)
		}
		want := "V" + strings.Repeat("0", 3) + string(rune('1'+i)) + "__"
		if i < 9 && !strings.HasPrefix(n, want) {
			t.Errorf("migration %d = %q, want prefix %q (no gaps)", i, n, want)
		}
	}
	body, err := migrations.FS.ReadFile(names[0])
	if err != nil || !strings.Contains(string(body), "CREATE TABLE error_issue") {
		t.Fatalf("V0001 unreadable or lacks error_issue: %v", err)
	}
}
