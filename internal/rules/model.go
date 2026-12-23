// Package rules implements metric rules (qits-3215): parsing .config/qits/observability.yml,
// loading on SoftwareRelease events, persisting and evaluating metric history,
// publishing RuleStateChanged events, and reconciling CRIT work issues.
package rules

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	StateOK      = "OK"
	StateWarn    = "WARN"
	StateCrit    = "CRIT"
	StateNoData  = "NO_DATA"
	StateInvalid = "INVALID"

	DirectionAbove = "above"
	DirectionBelow = "below"

	CauseAppeared  = "APPEARED"
	CauseEvaluated = "EVALUATED"
	CauseRemoved   = "REMOVED"

	NoteDeploysNothing = "repository deploys nothing"
	NoteNotEvaluated   = "not evaluated yet"

	MinWindow = time.Minute
	MaxWindow = 24 * time.Hour
	MinMargin = 5 * time.Minute
)

var (
	// ErrNotFound indicates a metric rule was not found.
	ErrNotFound = errors.New("metric rule not found")

	reRuleID     = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	reWindow     = regexp.MustCompile(`^(\d{1,5})([smhd])$`)
	reRoleSuffix = regexp.MustCompile(`-(?:go|java|js|ts|py|rs)?(?:service|frontend|app|daemon|oci|cli|lib|monorepo)$`)
)

// StateRank returns the listMetricRules sort rank (CRIT, WARN, NO_DATA, INVALID, OK).
func StateRank(state string) int {
	switch state {
	case StateCrit:
		return 0
	case StateWarn:
		return 1
	case StateNoData:
		return 2
	case StateInvalid:
		return 3
	case StateOK:
		return 4
	default:
		return 5
	}
}

// ParseState validates a query filter state string.
func ParseState(raw string) (string, bool) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case StateOK:
		return StateOK, true
	case StateWarn:
		return StateWarn, true
	case StateCrit:
		return StateCrit, true
	case StateNoData:
		return StateNoData, true
	case StateInvalid:
		return StateInvalid, true
	default:
		return "", false
	}
}

// Definition is one rule declared in .config/qits/observability.yml.
type Definition struct {
	ID          string            `json:"id"`
	Description *string           `json:"description,omitempty"`
	Metric      *string           `json:"metric,omitempty"`
	Where       map[string]string `json:"where"`
	Aggregation *string           `json:"aggregation,omitempty"`
	Window      *string           `json:"window,omitempty"`
	Warn        *float64          `json:"warn,omitempty"`
	Crit        *float64          `json:"crit,omitempty"`
	Direction   *string           `json:"direction,omitempty"`
}

// EffectiveDirection returns "above" or "below", or "" if invalid.
func (d Definition) EffectiveDirection() string {
	if d.Direction == nil || strings.TrimSpace(*d.Direction) == "" {
		return DirectionAbove
	}
	switch strings.ToLower(strings.TrimSpace(*d.Direction)) {
	case DirectionAbove:
		return DirectionAbove
	case DirectionBelow:
		return DirectionBelow
	default:
		return ""
	}
}

// WindowDuration parses d.Window into a time.Duration, or (0, false) if invalid.
func (d Definition) WindowDuration() (time.Duration, bool) {
	if d.Window == nil {
		return 0, false
	}
	return ParseWindow(*d.Window)
}

// ParseWindow parses "<n>s|m|h|d".
func ParseWindow(raw string) (time.Duration, bool) {
	m := reWindow.FindStringSubmatch(strings.TrimSpace(raw))
	if m == nil {
		return 0, false
	}
	n, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil {
		return 0, false
	}
	switch m[2] {
	case "s":
		return time.Duration(n) * time.Second, true
	case "m":
		return time.Duration(n) * time.Minute, true
	case "h":
		return time.Duration(n) * time.Hour, true
	case "d":
		return time.Duration(n) * 24 * time.Hour, true
	default:
		return 0, false
	}
}

// Validate checks static validity of d, returning an error string or "".
func (d Definition) Validate() string {
	if !reRuleID.MatchString(d.ID) {
		return "id must match [a-z0-9-]+ (at most 63 characters)"
	}
	if d.Metric == nil || strings.TrimSpace(*d.Metric) == "" {
		return "metric is required"
	}
	if d.Aggregation == nil || strings.TrimSpace(*d.Aggregation) == "" {
		return "aggregation is required"
	}
	if _, ok := ParseAggregation(*d.Aggregation); !ok {
		return fmt.Sprintf("unknown aggregation `%s` (avg, min, max, last, rate, increase, count, p50, p90, p95, p99)", *d.Aggregation)
	}
	if d.Window == nil || strings.TrimSpace(*d.Window) == "" {
		return "window is required"
	}
	dur, ok := ParseWindow(*d.Window)
	if !ok {
		return fmt.Sprintf("window `%s` does not read as a duration such as 30s, 5m or 1h", *d.Window)
	}
	if dur < MinWindow || dur > MaxWindow {
		return "window must be between 1m and 24h"
	}
	dir := d.EffectiveDirection()
	if dir == "" {
		return "direction must be above or below"
	}
	if d.Warn == nil && d.Crit == nil {
		return "at least one of warn and crit is required"
	}
	if d.Warn != nil && d.Crit != nil {
		if dir == DirectionAbove && *d.Warn > *d.Crit {
			return "warn must not be beyond crit for direction above"
		}
		if dir == DirectionBelow && *d.Warn < *d.Crit {
			return "warn must not be beyond crit for direction below"
		}
	}
	return ""
}

// MarshalJSONBytes encodes Definition into jsonb bytes.
func (d Definition) MarshalJSONBytes() ([]byte, error) {
	if d.Where == nil {
		d.Where = map[string]string{}
	}
	return json.Marshal(d)
}

// ParseDefinitionJSON decodes a stored jsonb Definition.
func ParseDefinitionJSON(raw []byte) (Definition, error) {
	var d Definition
	if err := json.Unmarshal(raw, &d); err != nil {
		return Definition{}, err
	}
	if d.Where == nil {
		d.Where = map[string]string{}
	}
	return d, nil
}

// DefinitionsEqual compares two Definitions semantically (ignoring jsonb key order).
func DefinitionsEqual(a, b Definition) bool {
	if a.ID != b.ID || !strPtrEq(a.Description, b.Description) || !strPtrEq(a.Metric, b.Metric) ||
		!strPtrEq(a.Aggregation, b.Aggregation) || !strPtrEq(a.Window, b.Window) ||
		!floatPtrEq(a.Warn, b.Warn) || !floatPtrEq(a.Crit, b.Crit) || !strPtrEq(a.Direction, b.Direction) {
		return false
	}
	if len(a.Where) != len(b.Where) {
		return false
	}
	for k, v := range a.Where {
		if b.Where[k] != v {
			return false
		}
	}
	return true
}

func strPtrEq(a, b *string) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return *a == *b
}

func floatPtrEq(a, b *float64) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return *a == *b
}

// Distribution stores an explicit or exponential histogram distribution in metric_rule_point.
type Distribution struct {
	Count          int64     `json:"count"`
	Sum            *float64  `json:"sum,omitempty"`
	Min            *float64  `json:"min,omitempty"`
	Max            *float64  `json:"max,omitempty"`
	Bounds         []float64 `json:"bounds,omitempty"`
	Counts         []int64   `json:"counts,omitempty"`
	Scale          *int32    `json:"scale,omitempty"`
	ZeroCount      *int64    `json:"zeroCount,omitempty"`
	PositiveOffset int32     `json:"positiveOffset,omitempty"`
	PositiveCounts []int64   `json:"positiveCounts,omitempty"`
	NegativeOffset int32     `json:"negativeOffset,omitempty"`
	NegativeCounts []int64   `json:"negativeCounts,omitempty"`
}

func (d Distribution) Exponential() bool { return d.Scale != nil }

// RulePoint is one stored metric point read by RuleEvaluator.
type RulePoint struct {
	SourceKey   string
	SeriesKey   string
	ObservedAt  time.Time
	Metric      string
	Attributes  map[string]string
	Type        string
	Temporality *string
	Value       float64
	Histogram   *Distribution
}

// Cumulative reports whether the point uses CUMULATIVE temporality.
func (p RulePoint) Cumulative() bool {
	return p.Temporality != nil && *p.Temporality == "CUMULATIVE"
}

// Matches reports whether p.Attributes contains every entry in where.
func (p RulePoint) Matches(where map[string]string) bool {
	for k, v := range where {
		if p.Attributes[k] != v {
			return false
		}
	}
	return true
}

// MetricRule is the domain model of a stored rule.
type MetricRule struct {
	RepositoryID string
	RuleID       string
	ProjectID    string
	RepoName     string
	Application  *string
	Version      string
	CommitSHA    *string
	Definition   Definition
	Error        *string
	Note         *string
	State        string
	StateSince   time.Time
	LastValue    *float64
	WarmingUp    bool
	CoveredFrom  *time.Time
	OpenIssue    *string
	UpdatedAt    time.Time
}

// Live reports whether the rule is valid and belongs to a deployed application.
func (r MetricRule) Live() bool {
	return r.Error == nil && r.Application != nil && *r.Application != ""
}

// SourceKey returns _service/<application> for a live rule.
func (r MetricRule) SourceKey() string {
	if r.Application == nil {
		return ""
	}
	return "_service/" + *r.Application
}

// Transition records a metric rule state transition.
type Transition struct {
	RepositoryID string
	ProjectID    string
	RepoName     string
	RuleID       string
	From         *string
	To           *string
	Value        *float64
	At           time.Time
	Cause        string
	Version      string
	OpenIssue    *string
	Description  *string
}

// --- Wire DTOs (matching docs/openapi.yml and golden masters) ---

// MetricRuleDto matches docs/openapi.yml MetricRuleDto.
type MetricRuleDto struct {
	RepositoryID string            `json:"repositoryId"`
	ProjectID    string            `json:"-"`           // finds the slug
	ProjectSlug  *string           `json:"projectSlug"` // null when qits-projects did not answer
	RepoName     string            `json:"repoName"`
	Application  *string           `json:"application"`
	RuleID       string            `json:"ruleId"`
	Description  *string           `json:"description"`
	Metric       *string           `json:"metric"`
	Where        map[string]string `json:"where"`
	Aggregation  *string           `json:"aggregation"`
	Window       *string           `json:"window"`
	Warn         *float64          `json:"warn"`
	Crit         *float64          `json:"crit"`
	Direction    string            `json:"direction"`
	State        string            `json:"state"`
	Since        time.Time         `json:"since"`
	Value        *float64          `json:"value"`
	WarmingUp    bool              `json:"warmingUp"`
	CoveredFrom  *time.Time        `json:"coveredFrom"`
	Error        *string           `json:"error"`
	Note         *string           `json:"note"`
	Version      string            `json:"version"`
	CommitSHA    *string           `json:"commitSha"`
	OpenIssue    *string           `json:"openIssue"`
}

// DtoOf converts MetricRule to MetricRuleDto.
func DtoOf(r MetricRule) MetricRuleDto {
	where := r.Definition.Where
	if where == nil {
		where = map[string]string{}
	}
	dir := DirectionAbove
	if r.Definition.Direction != nil && strings.TrimSpace(*r.Definition.Direction) != "" {
		dir = *r.Definition.Direction
	}
	var covered *time.Time
	if r.CoveredFrom != nil {
		u := r.CoveredFrom.UTC()
		covered = &u
	}
	return MetricRuleDto{
		RepositoryID: r.RepositoryID,
		ProjectID:    r.ProjectID,
		RepoName:     r.RepoName,
		Application:  r.Application,
		RuleID:       r.RuleID,
		Description:  r.Definition.Description,
		Metric:       r.Definition.Metric,
		Where:        where,
		Aggregation:  r.Definition.Aggregation,
		Window:       r.Definition.Window,
		Warn:         r.Definition.Warn,
		Crit:         r.Definition.Crit,
		Direction:    dir,
		State:        r.State,
		Since:        r.StateSince.UTC(),
		Value:        r.LastValue,
		WarmingUp:    r.WarmingUp,
		CoveredFrom:  covered,
		Error:        r.Error,
		Note:         r.Note,
		Version:      r.Version,
		CommitSHA:    r.CommitSHA,
		OpenIssue:    r.OpenIssue,
	}
}

// MetricRuleTransitionDto matches docs/openapi.yml MetricRuleTransitionDto.
type MetricRuleTransitionDto struct {
	At    time.Time `json:"at"`
	From  *string   `json:"from"`
	To    *string   `json:"to"`
	Value *float64  `json:"value"`
}

// MetricRuleValueDto matches docs/openapi.yml MetricRuleValueDto.
type MetricRuleValueDto struct {
	At    time.Time `json:"at"`
	Value *float64  `json:"value"`
	State string    `json:"state"`
}

// RuleStateChangedEvent matches Java events/RuleStateChanged wire JSON.
type RuleStateChangedEvent struct {
	EventID      string    `json:"eventId"`
	OccurredAt   time.Time `json:"occurredAt"`
	RepositoryID string    `json:"repositoryId"`
	ProjectID    string    `json:"projectId"`
	RepoName     string    `json:"repoName"`
	RuleID       string    `json:"ruleId"`
	Description  *string   `json:"description,omitempty"`
	From         *string   `json:"from,omitempty"`
	To           *string   `json:"to,omitempty"`
	Value        *float64  `json:"value,omitempty"`
	At           time.Time `json:"at"`
	Cause        string    `json:"cause"`
	Version      string    `json:"version"`
}

// CompareCalver compares two YYYY.MMDD.HHMMSS release versions numerically by dot-separated parts.
func CompareCalver(a, b string) int {
	left := strings.Split(strings.TrimSpace(a), ".")
	right := strings.Split(strings.TrimSpace(b), ".")
	n := len(left)
	if len(right) < n {
		n = len(right)
	}
	for i := 0; i < n; i++ {
		la, errA := strconv.ParseInt(left[i], 10, 64)
		lb, errB := strconv.ParseInt(right[i], 10, 64)
		if errA == nil && errB == nil {
			if la < lb {
				return -1
			}
			if la > lb {
				return 1
			}
		} else if left[i] < right[i] {
			return -1
		} else if left[i] > right[i] {
			return 1
		}
	}
	if len(left) < len(right) {
		return -1
	}
	if len(left) > len(right) {
		return 1
	}
	return 0
}

// ApplicationOfPackage extracts the last path segment of a docker image name.
func ApplicationOfPackage(packageName string) string {
	t := strings.TrimSpace(packageName)
	if t == "" {
		return ""
	}
	if idx := strings.LastIndexByte(t, '/'); idx >= 0 {
		t = t[idx+1:]
	}
	return t
}

// ApplicationOfRepository strips the platform role suffix from a repository name.
func ApplicationOfRepository(repoName string) string {
	t := strings.TrimSpace(repoName)
	if t == "" {
		return ""
	}
	stripped := reRoleSuffix.ReplaceAllString(t, "")
	if stripped == "" {
		return t
	}
	return stripped
}
