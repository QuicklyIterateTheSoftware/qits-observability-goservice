// Package bus wires qits-observability-goservice's durable eventstream listeners
// and event publisher adapter over qits-eventstream-golib.
package bus

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-eventstream-golib"
	"qits.wohlben.eu/qits-integrations-golib/tlscert"
	"qits.wohlben.eu/qits-observability-goservice/internal/peers"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
)

const (
	// ConsumerRuleReleases matches qits-observability-service's durable SoftwareRelease consumer ID.
	ConsumerRuleReleases = "obs-rules-software-release"
	// ConsumerCertificates handles public certificate rotation events for tlscert.Holder.
	ConsumerCertificates = "qits-observability-goservice-certificates"
)

// Deps holds dependencies for eventstream listeners.
type Deps struct {
	Rules       *rules.Service
	Certificate *tlscert.Holder
	Log         *slog.Logger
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
					return nil // malformed payload is settled rather than blocking catch-up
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
	_, err := b.Publish(ctx, eventstream.Event{
		Name:    name,
		Payload: payload,
	})
	return err
}
