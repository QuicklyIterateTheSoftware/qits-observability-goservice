package telemetry

import (
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// Wire record kind names shared by live stream frames and TelemetryFilter.
const (
	FilterKindLog    = "log"
	FilterKindSpan   = "span"
	FilterKindMetric = "metric"
)

type filterField string

const (
	fieldKind      filterField = "kind"
	fieldService   filterField = "service"
	fieldTraceID   filterField = "traceId"
	fieldSpanID    filterField = "spanId"
	fieldSeverity  filterField = "severity"
	fieldBody      filterField = "body"
	fieldName      filterField = "name"
	fieldStatus    filterField = "status"
	fieldEvent     filterField = "event"
	fieldAttribute filterField = "attribute"
	fieldResource  filterField = "resource"
)

func (f filterField) keyed() bool {
	return f == fieldAttribute || f == fieldResource
}

func parseField(wire string) (filterField, bool) {
	switch filterField(wire) {
	case fieldKind, fieldService, fieldTraceID, fieldSpanID, fieldSeverity,
		fieldBody, fieldName, fieldStatus, fieldEvent, fieldAttribute, fieldResource:
		return filterField(wire), true
	default:
		return "", false
	}
}

type filterOp string

const (
	opExact    filterOp = "exact"
	opPrefix   filterOp = "prefix"
	opExists   filterOp = "exists"
	opMin      filterOp = "min"
	opContains filterOp = "contains"
)

func parseOp(wire string) (filterOp, bool) {
	switch filterOp(wire) {
	case opExact, opPrefix, opExists, opMin, opContains:
		return filterOp(wire), true
	default:
		return "", false
	}
}

type filterCondition struct {
	field  filterField
	key    string
	op     filterOp
	text   string
	exists bool
	floor  int32
}

type filterGroup struct {
	conditions []filterCondition
}

// Filter matches records against ORed groups of ANDed conditions, matching
// Java TelemetryFilter's semantics and error wording verbatim.
type Filter struct {
	groups []filterGroup
}

// ForWorkspaces is f with only the groups that filter on the workspace: a
// condition on the resource attribute qits.workspace.id, other than that it is
// absent. Where the caller names no source, only these find workspace records.
func (f *Filter) ForWorkspaces() *Filter {
	if f.IsEmpty() {
		return FilterNothing
	}
	var asking []filterGroup
	for _, g := range f.groups {
		if slices.ContainsFunc(g.conditions, func(c filterCondition) bool {
			return c.field == fieldResource && c.key == WorkspaceAttribute && (c.op != opExists || c.exists)
		}) {
			asking = append(asking, g)
		}
	}
	return &Filter{groups: asking}
}

// FilterNothing matches no records.
var FilterNothing = &Filter{}

// IsEmpty reports whether the filter has no groups and matches nothing.
func (f *Filter) IsEmpty() bool {
	return f == nil || len(f.groups) == 0
}

// ParseSubscribeFrame parses a whole WebSocket frame {"subscribe": [...]}.
func ParseSubscribeFrame(raw []byte) (*Filter, error) {
	if !json.Valid(raw) {
		var v any
		return nil, fmt.Errorf("not JSON: %w", json.Unmarshal(raw, &v))
	}
	// Valid JSON that is not an object (an array, a string, null) is refused
	// with the same reason as Java's TelemetryFilter.parse, not as "not JSON".
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return nil, fmt.Errorf("a frame must be a JSON object: {\"subscribe\": [...]}")
	}
	sub, ok := obj["subscribe"]
	if !ok {
		return nil, fmt.Errorf("'subscribe' must be an array of groups")
	}
	return ParseFilterGroups(sub)
}

// ParseFilterGroups parses the groups array of a subscribe frame or records/search request.
func ParseFilterGroups(raw json.RawMessage) (*Filter, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, fmt.Errorf("'subscribe' must be an array of groups")
	}
	var rawGroups []json.RawMessage
	if err := json.Unmarshal(raw, &rawGroups); err != nil {
		return nil, fmt.Errorf("'subscribe' must be an array of groups")
	}
	groups := make([]filterGroup, 0, len(rawGroups))
	for gi, rg := range rawGroups {
		where := fmt.Sprintf("group %d", gi)
		var gObj map[string]json.RawMessage
		if err := json.Unmarshal(rg, &gObj); err != nil || gObj == nil {
			return nil, fmt.Errorf("%s must be an object: {\"conditions\": [...]}", where)
		}
		condRaw, ok := gObj["conditions"]
		if !ok || len(condRaw) == 0 || string(condRaw) == "null" {
			return nil, fmt.Errorf("%s: 'conditions' must be an array", where)
		}
		var rawConds []json.RawMessage
		if err := json.Unmarshal(condRaw, &rawConds); err != nil {
			return nil, fmt.Errorf("%s: 'conditions' must be an array", where)
		}
		conds := make([]filterCondition, 0, len(rawConds))
		for ci, rc := range rawConds {
			c, err := parseCondition(rc, fmt.Sprintf("%s, condition %d", where, ci))
			if err != nil {
				return nil, err
			}
			conds = append(conds, c)
		}
		groups = append(groups, filterGroup{conditions: conds})
	}
	if len(groups) == 0 {
		return FilterNothing, nil
	}
	return &Filter{groups: groups}, nil
}

func parseCondition(raw json.RawMessage, where string) (filterCondition, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return filterCondition{}, fmt.Errorf("%s must be an object: {\"field\", \"op\", \"value\"}", where)
	}
	fieldName, hasField := jsonText(obj["field"])
	field, ok := parseField(fieldName)
	if !hasField || !ok {
		return filterCondition{}, fmt.Errorf("%s: unknown field %s (kind, service, traceId, spanId, severity, body, name, status, event, attribute, resource)", where, quoted(fieldName, hasField))
	}
	opName, hasOp := jsonText(obj["op"])
	op, ok := parseOp(opName)
	if !hasOp || !ok {
		return filterCondition{}, fmt.Errorf("%s: unknown op %s (exact, prefix, exists, min, contains)", where, quoted(opName, hasOp))
	}
	var key string
	if field.keyed() {
		k, hasKey := jsonText(obj["key"])
		if !hasKey || k == "" {
			return filterCondition{}, fmt.Errorf("%s: field '%s' needs a 'key'", where, field)
		}
		key = k
	}
	valRaw := obj["value"]
	switch op {
	case opExists:
		var b bool
		if len(valRaw) == 0 || string(valRaw) == "null" || json.Unmarshal(valRaw, &b) != nil {
			return filterCondition{}, fmt.Errorf("%s: 'exists' needs a boolean value", where)
		}
		return filterCondition{field: field, key: key, op: op, exists: b}, nil
	case opMin:
		if field != fieldSeverity {
			return filterCondition{}, fmt.Errorf("%s: 'min' applies to severity only", where)
		}
		floor, err := parseMinSeverityJSON(valRaw, where)
		if err != nil {
			return filterCondition{}, err
		}
		return filterCondition{field: field, key: key, op: op, floor: floor}, nil
	case opExact, opPrefix, opContains:
		text, ok := jsonScalarText(valRaw)
		if !ok {
			return filterCondition{}, fmt.Errorf("%s: '%s' needs a string value", where, op)
		}
		if op == opContains {
			text = strings.ToLower(text)
		}
		return filterCondition{field: field, key: key, op: op, text: text}, nil
	default:
		return filterCondition{}, fmt.Errorf("%s: unknown op '%s'", where, op)
	}
}

func parseMinSeverityJSON(raw json.RawMessage, where string) (int32, error) {
	reason := where + ": 'min' needs TRACE, DEBUG, INFO, WARN, ERROR, FATAL or a number 1-24"
	if len(raw) == 0 || string(raw) == "null" {
		return 0, fmt.Errorf("%s", reason)
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		floor, err := SeverityFloor(s)
		if err != nil || floor == nil {
			return 0, fmt.Errorf("%s", reason)
		}
		return *floor, nil
	}
	var n int64
	if err := json.Unmarshal(raw, &n); err == nil && n >= 1 && n <= 24 {
		return int32(n), nil
	}
	return 0, fmt.Errorf("%s", reason)
}

func jsonText(raw json.RawMessage) (string, bool) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", false
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", false
	}
	return s, true
}

func jsonScalarText(raw json.RawMessage) (string, bool) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", false
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s, true
	}
	var b bool
	if err := json.Unmarshal(raw, &b); err == nil {
		return strconv.FormatBool(b), true
	}
	var num json.Number
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	if err := dec.Decode(&num); err == nil && num.String() != "" {
		// Ensure it really was a JSON number (not object/array).
		if raw[0] == '-' || (raw[0] >= '0' && raw[0] <= '9') {
			return num.String(), true
		}
	}
	return "", false
}

func quoted(val string, present bool) string {
	if !present {
		return "(missing)"
	}
	return "'" + val + "'"
}

// MatchesLog reports whether f matches lg.
func (f *Filter) MatchesLog(lg StoredLog) bool {
	if f.IsEmpty() {
		return false
	}
	return f.matches(func(field filterField, key string) []string {
		switch field {
		case fieldKind:
			return []string{FilterKindLog}
		case fieldService:
			return presentStr(lg.ServiceName)
		case fieldTraceID:
			return presentStr(lg.TraceID)
		case fieldSpanID:
			return presentStr(lg.SpanID)
		case fieldSeverity:
			if lg.SeverityNumber > 0 {
				return []string{strconv.Itoa(int(lg.SeverityNumber))}
			}
			return nil
		case fieldBody:
			return presentStr(lg.Body)
		case fieldAttribute:
			return presentStr(lg.Attributes[key])
		case fieldResource:
			return presentStr(lg.ResourceAttributes[key])
		default:
			return nil
		}
	})
}

// MatchesSpan reports whether f matches sp.
func (f *Filter) MatchesSpan(sp StoredSpan) bool {
	if f.IsEmpty() {
		return false
	}
	return f.matches(func(field filterField, key string) []string {
		switch field {
		case fieldKind:
			return []string{FilterKindSpan}
		case fieldService:
			return presentStr(sp.ServiceName)
		case fieldTraceID:
			return presentStr(sp.TraceID)
		case fieldSpanID:
			return presentStr(sp.SpanID)
		case fieldName:
			return presentStr(sp.Name)
		case fieldStatus:
			return presentStr(sp.Status)
		case fieldEvent:
			if len(sp.Events) == 0 {
				return nil
			}
			names := make([]string, 0, len(sp.Events))
			for _, e := range sp.Events {
				if e.Name != "" {
					names = append(names, e.Name)
				}
			}
			return names
		case fieldAttribute:
			return presentStr(sp.Attributes[key])
		case fieldResource:
			return presentStr(sp.ResourceAttributes[key])
		default:
			return nil
		}
	})
}

// MatchesMetric reports whether f matches pt.
func (f *Filter) MatchesMetric(pt MetricPoint) bool {
	if f.IsEmpty() {
		return false
	}
	return f.matches(func(field filterField, key string) []string {
		switch field {
		case fieldKind:
			return []string{FilterKindMetric}
		case fieldService:
			return presentStr(pt.ServiceName)
		case fieldName:
			return presentStr(pt.Name)
		case fieldAttribute:
			return presentStr(pt.Attributes[key])
		case fieldResource:
			return presentStr(pt.ResourceAttributes[key])
		default:
			return nil
		}
	})
}

func (f *Filter) matches(values func(filterField, string) []string) bool {
	for _, g := range f.groups {
		if allConditionsHold(g, values) {
			return true
		}
	}
	return false
}

func allConditionsHold(g filterGroup, values func(filterField, string) []string) bool {
	for _, c := range g.conditions {
		if !conditionHolds(c, values(c.field, c.key)) {
			return false
		}
	}
	return true
}

func conditionHolds(c filterCondition, vals []string) bool {
	if c.op == opExists {
		return (len(vals) == 0) != c.exists
	}
	for _, v := range vals {
		switch c.op {
		case opExact:
			if v == c.text {
				return true
			}
		case opPrefix:
			if strings.HasPrefix(v, c.text) {
				return true
			}
		case opContains:
			if strings.Contains(strings.ToLower(v), c.text) {
				return true
			}
		case opMin:
			n, err := strconv.Atoi(v)
			if err == nil && int32(n) >= c.floor {
				return true
			}
		}
	}
	return false
}

func presentStr(v string) []string {
	if v == "" {
		return nil
	}
	return []string{v}
}
