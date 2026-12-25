package contracts_test

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	certificatesgoldenmasters "qits.wohlben.eu/qits-certificates-golden-masters"
	"qits.wohlben.eu/qits-eventstream-golib"
	githostgoldenmasters "qits.wohlben.eu/qits-githost-golden-masters"
	"qits.wohlben.eu/qits-integrations-golib/contracts"
	"qits.wohlben.eu/qits-integrations-golib/tlscert"
	releasegoldenmasters "qits.wohlben.eu/qits-release-golden-masters"

	"qits.wohlben.eu/qits-observability-goservice/internal/bus"
	"qits.wohlben.eu/qits-observability-goservice/internal/peers"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

// listenerPacts are what the three durable listeners of internal/bus read of
// the events they subscribe to (qits-5245), from the payloads the providers
// recorded, through the service's real listeners (bus.Listeners):
//
//   - obs-rules-software-release-v2: SoftwareRelease (qits-release-service),
//     read as rules.Release: projectId, repoName, version, packageType,
//     packageName and the repository id from repoId. The Handle runs
//     rules.Service.HandleRelease over a database and a declaration source
//     that remembers what it was asked to read.
//   - obs-rules-repository-rename: RepositoryRenamed (qits-githost-goservice),
//     read as rules.Rename: repositoryId, newName.
//   - qits-observability-goservice-certificates: the two certificate events
//     (qits-certificates-service), through the tlscert.Holder.
func listenerPacts(t *testing.T) []contracts.ConsumerPact {
	release := contracts.MustReadGoldenMasters(t, releasegoldenmasters.FS, "qits-release-service")
	githost := contracts.MustReadGoldenMasters(t, githostgoldenmasters.FS, "qits-githost-goservice")
	certificates := contracts.MustReadGoldenMasters(t, certificatesgoldenmasters.FS, "qits-certificates-service")
	return []contracts.ConsumerPact{
		release.EventPact(t, "qits-observability-goservice", contracts.GoldenEvent{
			Event: "SoftwareRelease", Scenario: "release", Listener: bus.ConsumerRuleReleases,
			Consumes: []string{"projectId", "repoName", "repoId", "version", "packageType", "packageName"},
			Handle: func(ctx context.Context, payload []byte) error {
				var sent struct{ ProjectID, RepoName, Version string }
				if err := json.Unmarshal(payload, &sent); err != nil {
					return err
				}
				src := &readsSource{}
				svc := rules.NewService(rules.NewStore(testkit.OpenDB(t)), nil, src, nil, nil, "", 0, nil, slog.New(slog.DiscardHandler))
				if err := listener(t, bus.Deps{Rules: svc}, bus.ConsumerRuleReleases).Handle(ctx, nil, frame("SoftwareRelease", payload)); err != nil {
					return err
				}
				want := fmt.Sprintf("%s/%s@%s", sent.ProjectID, sent.RepoName, sent.Version)
				if !src.read(want) {
					return fmt.Errorf("the release was not loaded from %s: %v", want, src.reads)
				}
				return nil
			},
		}),
		githost.EventPact(t, "qits-observability-goservice", contracts.GoldenEvent{
			Event: "RepositoryRenamed", Scenario: "a-repository-is-archived", Listener: bus.ConsumerRepositoryRenames,
			Consumes: []string{"repositoryId", "newName"},
			Handle: func(ctx context.Context, payload []byte) error {
				var sent struct{ RepositoryID, NewName string }
				if err := json.Unmarshal(payload, &sent); err != nil {
					return err
				}
				store := rules.NewStore(testkit.OpenDB(t))
				svc := rules.NewService(store, nil, nil, nil, nil, "", 0, nil, slog.New(slog.DiscardHandler))
				if err := listener(t, bus.Deps{Rules: svc}, bus.ConsumerRepositoryRenames).Handle(ctx, nil, frame("RepositoryRenamed", payload)); err != nil {
					return err
				}
				got, err := store.PresentName(ctx, sent.RepositoryID, "released")
				if err != nil {
					return err
				}
				if got != sent.NewName {
					return fmt.Errorf("the repository is named %q, want %q", got, sent.NewName)
				}
				return nil
			},
		}),
		certificates.EventPact(t, "qits-observability-goservice",
			contracts.GoldenEvent{
				Event: tlscert.EventIssued, Scenario: "a-public-certificate-is-issued", Listener: bus.ConsumerCertificates,
				Consumes: []string{"kind", "serial", "names"}, Exact: []string{"kind"},
				Handle: handleCertificateEvent(t, tlscert.EventIssued),
			},
			contracts.GoldenEvent{
				Event: tlscert.EventExpiring, Scenario: "a-holder-keeps-a-superseded-certificate", Listener: bus.ConsumerCertificates,
				Consumes: []string{"kind", "serial", "currentSerial"}, Exact: []string{"kind"},
				Handle: handleCertificateEvent(t, tlscert.EventExpiring),
			},
		),
	}
}

func frame(name string, payload []byte) eventstream.Frame {
	return eventstream.Frame{ID: "contract-event", Name: name, Payload: string(payload), OccurredAt: time.Now()}
}

func listener(t *testing.T, d bus.Deps, id string) eventstream.Listener {
	for _, l := range bus.Listeners(d) {
		if l.ConsumerID == id {
			return l
		}
	}
	t.Fatalf("no listener %s", id)
	return eventstream.Listener{}
}

// readsSource is a rules.DeclarationSource with no declarations that remembers
// what it was asked for.
type readsSource struct {
	mu    sync.Mutex
	reads []string
}

func (s *readsSource) Read(_ context.Context, projectID, repoName, version, _ string) (*peers.Blob, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reads = append(s.reads, fmt.Sprintf("%s/%s@%s", projectID, repoName, version))
	return nil, nil
}

func (s *readsSource) read(want string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.reads {
		if r == want {
			return true
		}
	}
	return false
}

// handleCertificateEvent gives the payload to the certificate listener over a
// holder that starts with the placeholder and never runs: HandleEvent only
// asks Run to fetch, so nothing is fetched and the URL is never dialled.
func handleCertificateEvent(t *testing.T, name string) func(context.Context, []byte) error {
	return func(ctx context.Context, payload []byte) error {
		holder, err := tlscert.New(tlscert.Options{
			URL:               "https://certificates.invalid/certificates/api/public-certificate",
			Tokens:            noTokens{},
			ServedHosts:       []string{"observability.qits.example.test"},
			StartWithoutFiles: true,
			Log:               slog.New(slog.DiscardHandler),
		})
		if err != nil {
			t.Fatal(err)
		}
		return listener(t, bus.Deps{Certificate: holder}, bus.ConsumerCertificates).Handle(ctx, nil, frame(name, payload))
	}
}

// noTokens is a TokenSource for a holder that never fetches.
type noTokens struct{}

func (noTokens) Token(context.Context) (string, error) { return "", nil }
