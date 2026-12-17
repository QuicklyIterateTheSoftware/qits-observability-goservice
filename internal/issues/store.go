package issues

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/ids"
	"qits.wohlben.eu/qits-observability-goservice/internal/sourcemap"
	"qits.wohlben.eu/qits-observability-goservice/internal/store"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
)

const (
	StateOpen      = "OPEN"
	StateDismissed = "DISMISSED"
)

// ErrNotFound indicates no error issue exists for the fingerprint.
var ErrNotFound = errors.New("error issue not found")

// EventPublisher publishes domain events (ErrorIssueOpened, ErrorIssueRegressed)
// after the issue flush transaction commits.
type EventPublisher interface {
	Publish(ctx context.Context, name string, payload any) error
}

// ErrorIssueOpenedEvent matches Java events/ErrorIssueOpened wire JSON.
type ErrorIssueOpenedEvent struct {
	EventID        string    `json:"eventId"`
	OccurredAt     time.Time `json:"occurredAt"`
	Fingerprint    string    `json:"fingerprint"`
	ServiceName    string    `json:"serviceName"`
	ServiceVersion *string   `json:"serviceVersion,omitempty"`
	ExceptionType  *string   `json:"exceptionType,omitempty"`
	Location       *string   `json:"location,omitempty"`
	Message        string    `json:"message"`
	TraceID        *string   `json:"traceId,omitempty"`
}

// ErrorIssueRegressedEvent matches Java events/ErrorIssueRegressed wire JSON.
type ErrorIssueRegressedEvent struct {
	EventID        string     `json:"eventId"`
	OccurredAt     time.Time  `json:"occurredAt"`
	Fingerprint    string     `json:"fingerprint"`
	ServiceName    string     `json:"serviceName"`
	ServiceVersion *string    `json:"serviceVersion,omitempty"`
	ExceptionType  *string    `json:"exceptionType,omitempty"`
	Location       *string    `json:"location,omitempty"`
	Message        string     `json:"message"`
	TraceID        *string    `json:"traceId,omitempty"`
	DismissedAt    *time.Time `json:"dismissedAt,omitempty"`
	Regressions    int32      `json:"regressions"`
	Occurrences    int64      `json:"occurrences"`
}

// ErrorIssueDto matches docs/openapi.yml ErrorIssueDto.
type ErrorIssueDto struct {
	Fingerprint   string     `json:"fingerprint"`
	State         string     `json:"state"`
	ServiceName   string     `json:"serviceName"`
	ExceptionType *string    `json:"exceptionType"`
	Location      *string    `json:"location"`
	Message       string     `json:"message"`
	SampleMessage *string    `json:"sampleMessage"`
	SampleTraceID *string    `json:"sampleTraceId"`
	FirstSeen     time.Time  `json:"firstSeen"`
	LastSeen      time.Time  `json:"lastSeen"`
	FirstVersion  *string    `json:"firstVersion"`
	LastVersion   *string    `json:"lastVersion"`
	Occurrences   int64      `json:"occurrences"`
	Regressions   int32      `json:"regressions"`
	RegressedAt   *time.Time `json:"regressedAt"`
	DismissedAt   *time.Time `json:"dismissedAt"`
	DismissedBy   *string    `json:"dismissedBy"`
}

// ErrorIssueHourDto matches docs/openapi.yml ErrorIssueHourDto.
type ErrorIssueHourDto struct {
	Hour  time.Time `json:"hour"`
	Count int64     `json:"count"`
}

// ErrorIssueDetailDto matches docs/openapi.yml ErrorIssueDetailDto.
type ErrorIssueDetailDto struct {
	Fingerprint      string              `json:"fingerprint"`
	State            string              `json:"state"`
	ServiceName      string              `json:"serviceName"`
	ExceptionType    *string             `json:"exceptionType"`
	Location         *string             `json:"location"`
	Message          string              `json:"message"`
	SampleMessage    *string             `json:"sampleMessage"`
	SampleTraceID    *string             `json:"sampleTraceId"`
	FirstSeen        time.Time           `json:"firstSeen"`
	LastSeen         time.Time           `json:"lastSeen"`
	FirstVersion     *string             `json:"firstVersion"`
	LastVersion      *string             `json:"lastVersion"`
	Occurrences      int64               `json:"occurrences"`
	Regressions      int32               `json:"regressions"`
	RegressedAt      *time.Time          `json:"regressedAt"`
	DismissedAt      *time.Time          `json:"dismissedAt"`
	DismissedBy      *string             `json:"dismissedBy"`
	SampleStacktrace *string             `json:"sampleStacktrace"`
	Hourly           []ErrorIssueHourDto `json:"hourly"`
}

// Page is returned by Store.List.
type Page struct {
	Issues    []ErrorIssueDto `json:"issues"`
	Total     int64           `json:"total"`
	Truncated bool            `json:"truncated"`
}

// Delta is one fingerprint's aggregated batch ready for persistence.
type Delta struct {
	Fingerprint      string
	ServiceName      string
	ExceptionType    *string
	Location         *string
	Message          string
	SampleMessage    *string
	SampleStacktrace *string
	SampleTraceID    *string
	FirstSeen        time.Time
	LastSeen         time.Time
	FirstVersion     *string
	LastVersion      *string
	Occurrences      int64
	Hourly           map[time.Time]int64
}

// FlushOutcome reports newly opened and regressed issues after Apply commits.
type FlushOutcome struct {
	Opened    []store.ErrorIssue
	Regressed []Regression
}

// Regression pairs a reopened issue with the regressing occurrence's timestamp & version.
type Regression struct {
	Issue          store.ErrorIssue
	OccurredAt     time.Time
	ServiceVersion *string
}

// HourOf truncates t to the start of its UTC hour.
func HourOf(t time.Time) time.Time {
	return t.UTC().Truncate(time.Hour)
}

// Store persists error issues and hourly buckets in PostgreSQL via sqlc.
type Store struct {
	pool *db.Pool
	q    *store.Queries
	pub  EventPublisher
	log  *slog.Logger
}

// NewStore builds a Store over pool.
func NewStore(pool *db.Pool, pub EventPublisher, log *slog.Logger) *Store {
	if log == nil {
		log = slog.Default()
	}
	return &Store{
		pool: pool,
		q:    store.New(pool),
		pub:  pub,
		log:  log,
	}
}

// Apply folds deltas into error_issue and error_issue_hour in one transaction,
// publishing ErrorIssueOpened / ErrorIssueRegressed events ONLY after commit.
func (s *Store) Apply(ctx context.Context, deltas []Delta, now time.Time) (FlushOutcome, error) {
	if len(deltas) == 0 {
		return FlushOutcome{}, nil
	}
	ordered := append([]Delta(nil), deltas...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Fingerprint < ordered[j].Fingerprint })

	at := now.UTC().Truncate(time.Microsecond)
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return FlushOutcome{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	qtx := s.q.WithTx(tx)

	var outcome FlushOutcome
	for _, d := range ordered {
		d.FirstSeen = d.FirstSeen.UTC().Truncate(time.Microsecond)
		d.LastSeen = d.LastSeen.UTC().Truncate(time.Microsecond)
		existing, err := qtx.GetErrorIssueForUpdate(ctx, d.Fingerprint)
		if errors.Is(err, pgx.ErrNoRows) {
			row := store.ErrorIssue{
				Fingerprint:      d.Fingerprint,
				State:            StateOpen,
				ServiceName:      d.ServiceName,
				ExceptionType:    d.ExceptionType,
				Location:         d.Location,
				Message:          d.Message,
				SampleMessage:    d.SampleMessage,
				SampleStacktrace: d.SampleStacktrace,
				SampleTraceID:    d.SampleTraceID,
				FirstSeen:        d.FirstSeen,
				LastSeen:         d.LastSeen,
				FirstVersion:     d.FirstVersion,
				LastVersion:      d.LastVersion,
				Occurrences:      d.Occurrences,
				Regressions:      0,
			}
			if err := qtx.InsertErrorIssue(ctx, store.InsertErrorIssueParams{
				Fingerprint:      row.Fingerprint,
				State:            row.State,
				ServiceName:      row.ServiceName,
				ExceptionType:    row.ExceptionType,
				Location:         row.Location,
				Message:          row.Message,
				SampleMessage:    row.SampleMessage,
				SampleStacktrace: row.SampleStacktrace,
				SampleTraceID:    row.SampleTraceID,
				FirstSeen:        row.FirstSeen,
				LastSeen:         row.LastSeen,
				FirstVersion:     row.FirstVersion,
				LastVersion:      row.LastVersion,
				Occurrences:      row.Occurrences,
				Regressions:      row.Regressions,
				RegressedAt:      row.RegressedAt,
				DismissedAt:      row.DismissedAt,
				DismissedBy:      row.DismissedBy,
			}); err != nil {
				return FlushOutcome{}, err
			}
			outcome.Opened = append(outcome.Opened, row)
		} else if err != nil {
			return FlushOutcome{}, err
		} else {
			newest := !d.LastSeen.Before(existing.LastSeen)
			earliest := d.FirstSeen.Before(existing.FirstSeen)
			reopened := existing.State == StateDismissed

			merged := existing
			merged.State = StateOpen
			if newest {
				merged.SampleMessage = d.SampleMessage
				if d.SampleStacktrace != nil {
					merged.SampleStacktrace = d.SampleStacktrace
				}
				if d.SampleTraceID != nil {
					merged.SampleTraceID = d.SampleTraceID
				}
				merged.LastSeen = d.LastSeen
				merged.LastVersion = d.LastVersion
			}
			if earliest {
				merged.FirstSeen = d.FirstSeen
			}
			if earliest || existing.FirstVersion == nil {
				merged.FirstVersion = d.FirstVersion
			}
			merged.Occurrences = existing.Occurrences + d.Occurrences
			if reopened {
				merged.Regressions = existing.Regressions + 1
				cp := at
				merged.RegressedAt = &cp
			}
			if err := qtx.UpdateErrorIssue(ctx, store.UpdateErrorIssueParams{
				Fingerprint:      merged.Fingerprint,
				State:            merged.State,
				SampleMessage:    merged.SampleMessage,
				SampleStacktrace: merged.SampleStacktrace,
				SampleTraceID:    merged.SampleTraceID,
				FirstSeen:        merged.FirstSeen,
				LastSeen:         merged.LastSeen,
				FirstVersion:     merged.FirstVersion,
				LastVersion:      merged.LastVersion,
				Occurrences:      merged.Occurrences,
				Regressions:      merged.Regressions,
				RegressedAt:      merged.RegressedAt,
				DismissedAt:      merged.DismissedAt,
				DismissedBy:      merged.DismissedBy,
			}); err != nil {
				return FlushOutcome{}, err
			}
			if reopened {
				outcome.Regressed = append(outcome.Regressed, Regression{
					Issue:          merged,
					OccurredAt:     d.FirstSeen,
					ServiceVersion: d.FirstVersion,
				})
			}
		}

		// Upsert hourly counts in sorted hour order.
		hours := make([]time.Time, 0, len(d.Hourly))
		for h := range d.Hourly {
			hours = append(hours, h)
		}
		sort.Slice(hours, func(i, j int) bool { return hours[i].Before(hours[j]) })
		for _, h := range hours {
			if err := qtx.UpsertErrorIssueHour(ctx, store.UpsertErrorIssueHourParams{
				Fingerprint: d.Fingerprint,
				Hour:        HourOf(h),
				Count:       d.Hourly[h],
			}); err != nil {
				return FlushOutcome{}, err
			}
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return FlushOutcome{}, err
	}

	// Announce only after commit so rollbacks never leak events.
	s.announce(ctx, outcome)
	return outcome, nil
}

func (s *Store) announce(ctx context.Context, outcome FlushOutcome) {
	if s.pub == nil {
		return
	}
	for _, iss := range outcome.Opened {
		ev := ErrorIssueOpenedEvent{
			EventID:        ids.New().String(),
			OccurredAt:     iss.FirstSeen.UTC(),
			Fingerprint:    iss.Fingerprint,
			ServiceName:    iss.ServiceName,
			ServiceVersion: iss.FirstVersion,
			ExceptionType:  iss.ExceptionType,
			Location:       iss.Location,
			Message:        iss.Message,
			TraceID:        iss.SampleTraceID,
		}
		if err := s.pub.Publish(ctx, "ErrorIssueOpened", ev); err != nil {
			s.log.Debug("failed to publish ErrorIssueOpened", "fingerprint", iss.Fingerprint, "error", err)
		}
	}
	for _, reg := range outcome.Regressed {
		iss := reg.Issue
		ev := ErrorIssueRegressedEvent{
			EventID:        ids.New().String(),
			OccurredAt:     reg.OccurredAt.UTC(),
			Fingerprint:    iss.Fingerprint,
			ServiceName:    iss.ServiceName,
			ServiceVersion: reg.ServiceVersion,
			ExceptionType:  iss.ExceptionType,
			Location:       iss.Location,
			Message:        iss.Message,
			TraceID:        iss.SampleTraceID,
			DismissedAt:    iss.DismissedAt,
			Regressions:    iss.Regressions,
			Occurrences:    iss.Occurrences,
		}
		if err := s.pub.Publish(ctx, "ErrorIssueRegressed", ev); err != nil {
			s.log.Debug("failed to publish ErrorIssueRegressed", "fingerprint", iss.Fingerprint, "error", err)
		}
	}
}

// List implements listErrorIssues.
func (s *Store) List(ctx context.Context, state *string, service *string, limit int) (Page, error) {
	rows, err := s.q.ListErrorIssues(ctx, store.ListErrorIssuesParams{
		Limit:       int32(limit),
		State:       state,
		ServiceName: service,
	})
	if err != nil {
		return Page{}, err
	}
	total, err := s.q.CountErrorIssues(ctx, store.CountErrorIssuesParams{
		State:       state,
		ServiceName: service,
	})
	if err != nil {
		return Page{}, err
	}
	out := make([]ErrorIssueDto, len(rows))
	for i, r := range rows {
		out[i] = issueDtoOf(r)
	}
	return Page{
		Issues:    out,
		Total:     total,
		Truncated: total > int64(len(out)),
	}, nil
}

// Get implements getErrorIssue with hourly buckets from since onward.
func (s *Store) Get(ctx context.Context, fingerprint string, since time.Time) (ErrorIssueDetailDto, error) {
	row, err := s.q.GetErrorIssue(ctx, fingerprint)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrorIssueDetailDto{}, ErrNotFound
	}
	if err != nil {
		return ErrorIssueDetailDto{}, err
	}
	hours, err := s.q.ListErrorIssueHours(ctx, store.ListErrorIssueHoursParams{
		Fingerprint: fingerprint,
		Hour:        since.UTC().Truncate(time.Microsecond),
	})
	if err != nil {
		return ErrorIssueDetailDto{}, err
	}
	hdto := make([]ErrorIssueHourDto, len(hours))
	for i, h := range hours {
		hdto[i] = ErrorIssueHourDto{Hour: h.Hour.UTC(), Count: h.Count}
	}
	return detailDtoOf(row, hdto), nil
}

// Dismiss implements dismissErrorIssue (idempotent).
func (s *Store) Dismiss(ctx context.Context, fingerprint string, by *string, now time.Time) (ErrorIssueDto, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return ErrorIssueDto{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	qtx := s.q.WithTx(tx)

	row, err := qtx.GetErrorIssueForUpdate(ctx, fingerprint)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrorIssueDto{}, ErrNotFound
	}
	if err != nil {
		return ErrorIssueDto{}, err
	}
	if row.State != StateDismissed {
		at := now.UTC().Truncate(time.Microsecond)
		row.State = StateDismissed
		row.DismissedAt = &at
		row.DismissedBy = by
		if err := qtx.UpdateErrorIssue(ctx, store.UpdateErrorIssueParams{
			Fingerprint:      row.Fingerprint,
			State:            row.State,
			SampleMessage:    row.SampleMessage,
			SampleStacktrace: row.SampleStacktrace,
			SampleTraceID:    row.SampleTraceID,
			FirstSeen:        row.FirstSeen,
			LastSeen:         row.LastSeen,
			FirstVersion:     row.FirstVersion,
			LastVersion:      row.LastVersion,
			Occurrences:      row.Occurrences,
			Regressions:      row.Regressions,
			RegressedAt:      row.RegressedAt,
			DismissedAt:      row.DismissedAt,
			DismissedBy:      row.DismissedBy,
		}); err != nil {
			return ErrorIssueDto{}, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return ErrorIssueDto{}, err
	}
	return issueDtoOf(row), nil
}

// PurgeHoursBefore deletes error_issue_hour rows older than cutoff.
func (s *Store) PurgeHoursBefore(ctx context.Context, cutoff time.Time) (int64, error) {
	return s.q.PurgeErrorIssueHoursBefore(ctx, cutoff.UTC().Truncate(time.Microsecond))
}

// Clear empties error_issue tables (test seam).
func (s *Store) Clear(ctx context.Context) error {
	_, err := s.pool.Exec(ctx, "TRUNCATE TABLE error_issue_hour, error_issue")
	return err
}

func issueDtoOf(r store.ErrorIssue) ErrorIssueDto {
	return ErrorIssueDto{
		Fingerprint:   r.Fingerprint,
		State:         r.State,
		ServiceName:   r.ServiceName,
		ExceptionType: r.ExceptionType,
		Location:      r.Location,
		Message:       r.Message,
		SampleMessage: r.SampleMessage,
		SampleTraceID: r.SampleTraceID,
		FirstSeen:     r.FirstSeen.UTC(),
		LastSeen:      r.LastSeen.UTC(),
		FirstVersion:  r.FirstVersion,
		LastVersion:   r.LastVersion,
		Occurrences:   r.Occurrences,
		Regressions:   r.Regressions,
		RegressedAt:   utcPtr(r.RegressedAt),
		DismissedAt:   utcPtr(r.DismissedAt),
		DismissedBy:   r.DismissedBy,
	}
}

func detailDtoOf(r store.ErrorIssue, hourly []ErrorIssueHourDto) ErrorIssueDetailDto {
	return ErrorIssueDetailDto{
		Fingerprint:      r.Fingerprint,
		State:            r.State,
		ServiceName:      r.ServiceName,
		ExceptionType:    r.ExceptionType,
		Location:         r.Location,
		Message:          r.Message,
		SampleMessage:    r.SampleMessage,
		SampleTraceID:    r.SampleTraceID,
		FirstSeen:        r.FirstSeen.UTC(),
		LastSeen:         r.LastSeen.UTC(),
		FirstVersion:     r.FirstVersion,
		LastVersion:      r.LastVersion,
		Occurrences:      r.Occurrences,
		Regressions:      r.Regressions,
		RegressedAt:      utcPtr(r.RegressedAt),
		DismissedAt:      utcPtr(r.DismissedAt),
		DismissedBy:      r.DismissedBy,
		SampleStacktrace: r.SampleStacktrace,
		Hourly:           hourly,
	}
}

func utcPtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}

// --- In-memory Aggregator (non-blocking ingest, periodic flush) ---

// Aggregator folds fingerprinted ERROR logs in memory and flushes them in batches.
type Aggregator struct {
	fp         *Fingerprinter
	store      *Store
	maxPending int
	now        func() time.Time
	log        *slog.Logger

	mu      sync.Mutex
	pending map[string]*pendingIssue
	flushMu sync.Mutex

	dropped       atomic.Int64
	failedFlushes atomic.Int64
	lastWarnMs    atomic.Int64
}

type pendingIssue struct {
	fingerprint      string
	serviceName      string
	exceptionType    *string
	location         *string
	message          string
	hourly           map[time.Time]int64
	count            int64
	first            time.Time
	hasFirst         bool
	firstVersion     *string
	last             time.Time
	hasLast          bool
	lastVersion      *string
	sampleMessage    *string
	stackAt          time.Time
	hasStack         bool
	sampleStacktrace *string
	traceAt          time.Time
	hasTrace         bool
	sampleTraceID    *string
}

// NewAggregator creates an Aggregator with maxPending distinct fingerprints per window.
func NewAggregator(fp *Fingerprinter, st *Store, maxPending int, now func() time.Time, log *slog.Logger) *Aggregator {
	if maxPending <= 0 {
		maxPending = 1000
	}
	if now == nil {
		now = time.Now
	}
	if log == nil {
		log = slog.Default()
	}
	return &Aggregator{
		fp:         fp,
		store:      st,
		maxPending: maxPending,
		now:        now,
		log:        log,
		pending:    make(map[string]*pendingIssue),
	}
}

// Offer folds stamped ERROR logs into the pending window without touching Postgres.
func (a *Aggregator) Offer(logs []telemetry.StoredLog) {
	if a == nil || a.store == nil || len(logs) == 0 {
		return
	}
	var dropped int64
	a.mu.Lock()
	for _, lg := range logs {
		if lg.Attributes[telemetry.FingerprintAttribute] == "" {
			continue
		}
		fp := a.fp.Compute(lg)
		entry := a.pending[fp.Hash]
		if entry == nil {
			if len(a.pending) >= a.maxPending {
				dropped++
				continue
			}
			entry = &pendingIssue{
				fingerprint:   fp.Hash,
				serviceName:   lg.ServiceName,
				exceptionType: emptyPtr(fp.Type),
				location:      emptyPtr(fp.Location),
				message:       NormaliseMessage(lg.Body),
				hourly:        make(map[time.Time]int64),
			}
			a.pending[fp.Hash] = entry
		}
		entry.fold(lg)
	}
	a.mu.Unlock()
	if dropped > 0 {
		total := a.dropped.Add(dropped)
		a.warn(fmt.Sprintf("error-issue window full at %d fingerprints (%d occurrences dropped so far)", a.maxPending, total))
	}
}

func (p *pendingIssue) fold(lg telemetry.StoredLog) {
	var at time.Time
	if lg.EpochNanos != 0 {
		at = time.Unix(0, lg.EpochNanos).UTC()
	} else {
		at = time.UnixMilli(lg.ReceivedAtMillis).UTC()
	}
	at = at.Truncate(time.Microsecond)
	ver := emptyPtr(lg.ResourceAttributes["service.version"])
	body := emptyPtr(cutStr(lg.Body, MaxSampleMessage))
	stack := emptyPtr(cutStr(sampleStack(lg.Attributes), MaxSampleStacktrace))
	traceID := emptyPtr(lg.TraceID)

	p.count++
	p.hourly[HourOf(at)]++
	if !p.hasFirst || at.Before(p.first) {
		p.hasFirst = true
		p.first = at
		p.firstVersion = ver
	}
	if !p.hasLast || !at.Before(p.last) {
		p.hasLast = true
		p.last = at
		p.lastVersion = ver
		p.sampleMessage = body
	}
	if stack != nil && (!p.hasStack || !at.Before(p.stackAt)) {
		p.hasStack = true
		p.stackAt = at
		p.sampleStacktrace = stack
	}
	if traceID != nil && (!p.hasTrace || !at.Before(p.traceAt)) {
		p.hasTrace = true
		p.traceAt = at
		p.sampleTraceID = traceID
	}
}

// Flush swaps out the pending window and persists it in one transaction.
func (a *Aggregator) Flush(ctx context.Context) int {
	if a == nil || a.store == nil {
		return 0
	}
	a.flushMu.Lock()
	defer a.flushMu.Unlock()

	a.mu.Lock()
	if len(a.pending) == 0 {
		a.mu.Unlock()
		return 0
	}
	window := a.pending
	a.pending = make(map[string]*pendingIssue)
	a.mu.Unlock()

	deltas := make([]Delta, 0, len(window))
	for _, entry := range window {
		deltas = append(deltas, Delta{
			Fingerprint:      entry.fingerprint,
			ServiceName:      entry.serviceName,
			ExceptionType:    entry.exceptionType,
			Location:         entry.location,
			Message:          entry.message,
			SampleMessage:    entry.sampleMessage,
			SampleStacktrace: entry.sampleStacktrace,
			SampleTraceID:    entry.sampleTraceID,
			FirstSeen:        entry.first,
			LastSeen:         entry.last,
			FirstVersion:     entry.firstVersion,
			LastVersion:      entry.lastVersion,
			Occurrences:      entry.count,
			Hourly:           entry.hourly,
		})
	}
	if _, err := a.store.Apply(ctx, deltas, a.now()); err != nil {
		n := a.failedFlushes.Add(1)
		// WARN (never ERROR, which would feed our own error issues).
		a.warn(fmt.Sprintf("error-issue flush failed (%d failed flushes): %v", n, err))
	}
	return len(deltas)
}

func (a *Aggregator) warn(msg string) {
	nowMs := a.now().UnixMilli()
	last := a.lastWarnMs.Load()
	if last != 0 && nowMs-last < 60_000 {
		return
	}
	if a.lastWarnMs.CompareAndSwap(last, nowMs) {
		a.log.Warn(msg)
	}
}

func sampleStack(attrs map[string]string) string {
	if m := attrs[sourcemap.MappedStacktrace]; m != "" {
		return m
	}
	return attrs["exception.stacktrace"]
}

func cutStr(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max]
}

func emptyPtr(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
