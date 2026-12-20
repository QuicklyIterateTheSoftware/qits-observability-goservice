package config

import "testing"

// The githost defaults to its platform host, which gets the service's bearer,
// not to the plain-http wire alias, which did not (qits-4266).
func TestGithostURLDefaultsToPlatformHost(t *testing.T) {
	t.Setenv("QITS_DOMAIN", "example.test")
	t.Setenv("QITS_OBSERVABILITY_GITHOST_URL", "")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.GithostURL != "https://githost.qits.example.test" {
		t.Fatalf("GithostURL = %q", cfg.GithostURL)
	}
}

func TestGithostURLFallsBackToWireAliasWithoutDomain(t *testing.T) {
	t.Setenv("QITS_DOMAIN", "")
	t.Setenv("QITS_ENVIRONMENT", "dev")
	t.Setenv("QITS_OBSERVABILITY_GITHOST_URL", "")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.GithostURL != "http://dev-qits-githost-goservice:8080" {
		t.Fatalf("GithostURL = %q", cfg.GithostURL)
	}
}

func TestGithostURLOverride(t *testing.T) {
	t.Setenv("QITS_DOMAIN", "example.test")
	t.Setenv("QITS_OBSERVABILITY_GITHOST_URL", "http://githost.internal:8080/")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.GithostURL != "http://githost.internal:8080" {
		t.Fatalf("GithostURL = %q", cfg.GithostURL)
	}
}
