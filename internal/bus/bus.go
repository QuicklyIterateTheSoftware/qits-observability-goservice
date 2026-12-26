// Package bus wires qits-observability-goservice's durable eventstream listeners
// and event publisher adapter over qits-eventstream-golib.
package bus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-eventstream-golib"
	"qits.wohlben.eu/qits-integrations-golib/tlscert"
	"qits.wohlben.eu/qits-observability-goservice/internal/issues"
	"qits.wohlben.eu/qits-observability-goservice/internal/peers"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
)

const (
	// ConsumerRuleReleases is the durable SoftwareRelease consumer that loads
	// metric rules. It is storage: a new value is a new consumer, which reads the
	// whole log again from the epoch. It was "obs-rules-software-release"
	// (qits-observability-service's id) until qits-4266: that consumer read
	// `repositoryId`, which no SoftwareRelease carries, and settled every release
	// without loading a rule, so its watermark stands past releases it never
	// applied. The -v2 id replays the log once so every repository's current
	// observability.yml loads without waiting for its next release.
	ConsumerRuleReleases = "obs-rules-software-release-v2"
	// ConsumerRepositoryRenames is the durable RepositoryRenamed consumer
	// (qits-5162). It reads the log from the epoch once, which corrects the
	// renames from before it. It is storage: never rename it.
	ConsumerRepositoryRenames = "obs-rules-repository-rename"
	// ConsumerCertificates handles public certificate rotation events for tlscert.Holder.
	ConsumerCertificates = "qits-observability-goservice-certificates"
)

// Deps holds dependencies for eventstream listeners.
type Deps struct {
	Rules       *rules.Service
	Certificate *tlscert.Holder
	Log         *slog.Logger
	// CaughtUp answers nil once the durable listeners have read to the head of
	// the log (eventstream.Bus.Ready). Until then a SoftwareRelease is a replay:
	// it is queued, newest per repository, rather than loaded, so a replay never
	// walks a repository through its old configurations. Nil loads every
	// release at once.
	CaughtUp func(context.Context) error
}

// Listeners builds the durable listeners registered on eventstream.New.
func Listeners(d Deps) []eventstream.Listener {
	list := []eventstream.Listener{
		{
			ConsumerID:      ConsumerRuleReleases,
			Names:           []string{"SoftwareRelease"},
			ReplayFromEpoch: true,
			Handle: func(ctx context.Context, _ pgx.Tx, f eventstream.Frame) error {
				if d.Rules == nil {
					return nil
				}
				var rel rules.Release
				if err := json.Unmarshal([]byte(f.Payload), &rel); err != nil {
					if d.Log != nil {
						d.Log.Warn("malformed SoftwareRelease settled without loading metric rules", "event", f.ID, "error", err)
					}
					return nil // malformed payload is settled rather than blocking catch-up
				}
				if d.CaughtUp != nil && d.CaughtUp(ctx) != nil {
					return d.Rules.QueueRelease(ctx, rel)
				}
				_, err := d.Rules.HandleRelease(ctx, rel, nil)
				if err != nil {
					var re *peers.ReadError
					if errors.As(err, &re) && !re.Retryable {
						if d.Log != nil {
							d.Log.Warn("non-retryable githost read error for rule release", "error", err)
						}
						return nil
					}
					return err
				}
				return nil
			},
		},
		{
			ConsumerID:      ConsumerRepositoryRenames,
			Names:           []string{"RepositoryRenamed"},
			ReplayFromEpoch: true,
			Handle: func(ctx context.Context, _ pgx.Tx, f eventstream.Frame) error {
				if d.Rules == nil {
					return nil
				}
				r := rules.Rename{At: f.OccurredAt}
				if err := json.Unmarshal([]byte(f.Payload), &r); err != nil {
					if d.Log != nil {
						d.Log.Warn("malformed RepositoryRenamed settled without a new name", "event", f.ID, "error", err)
					}
					return nil
				}
				return d.Rules.HandleRename(ctx, r)
			},
		},
	}
	if d.Certificate != nil {
		list = append(list, eventstream.Listener{
			ConsumerID: ConsumerCertificates,
			Names:      []string{tlscert.EventIssued, tlscert.EventExpiring},
			Handle: func(_ context.Context, _ pgx.Tx, f eventstream.Frame) error {
				return d.Certificate.HandleEvent(f.Name, []byte(f.Payload))
			},
		})
	}
	return list
}

// eventKeep is how long qits-events keeps each event published here. The publisher decides: the
// events consumers rebuild their state from are for good, and every other one is kept at least
// 8 days, as waits read 7 days back (qits-5391).
var eventKeep = map[string]eventstream.Keep{
	issues.EventErrorIssueOpened:    eventstream.KeepDays(30),
	issues.EventErrorIssueRegressed: eventstream.KeepDays(30),
	rules.EventRuleStateChanged:     eventstream.KeepDays(30),
}

// Publisher adapts *eventstream.Bus to the issues/rules EventPublisher interfaces.
// A nil Bus is a safe no-op; SetBus allows wiring after services are constructed.
type Publisher struct {
	mu  sync.RWMutex
	bus *eventstream.Bus
}

// SetBus attaches b to the publisher.
func (p *Publisher) SetBus(b *eventstream.Bus) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.bus = b
}

// Publish emits one domain event through eventstream.Bus.
func (p *Publisher) Publish(ctx context.Context, name string, payload any) error {
	p.mu.RLock()
	b := p.bus
	p.mu.RUnlock()
	if b == nil {
		return nil
	}
	keep, ok := eventKeep[name]
	if !ok {
		return fmt.Errorf("publish %s: no Keep declared for this event", name)
	}
	id, at := stamp(payload)
	_, err := b.Publish(ctx, eventstream.Event{
		ID:         id,
		Name:       name,
		OccurredAt: at,
		Payload:    payload,
		Keep:       keep,
	})
	return err
}

// stamp reads the event's own eventId and occurredAt from its payload, so the
// envelope carries them as the Java QitsEvent did: an ErrorIssueOpened
// happened at the issue's first_seen and a RuleStateChanged at the
// transition, not when the flush got round to publishing it. A payload
// without them (or with an eventId that is no UUID) leaves the bus to pick.
func stamp(payload any) (string, time.Time) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", time.Time{}
	}
	var head struct {
		EventID    string    `json:"eventId"`
		OccurredAt time.Time `json:"occurredAt"`
	}
	if json.Unmarshal(raw, &head) != nil {
		return "", time.Time{}
	}
	if _, err := uuid.Parse(head.EventID); err != nil {
		head.EventID = ""
	}
	return head.EventID, head.OccurredAt
}
