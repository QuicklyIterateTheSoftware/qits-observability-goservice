// Package sourcemap maps browser ERROR logs' minified stack traces through
// published v3 source maps (@sourcemaps/<application>), stripping sender-supplied
// derived attributes on every log.
package sourcemap

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
)

const (
	MappedStacktrace    = "qits.error.mapped-stacktrace"
	MappedLocation      = "qits.error.mapped-location"
	BrowserSuffix       = "-browser"
	maxMappedStacktrace = 16384
)

var (
	reVersion = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
	reSite    = regexp.MustCompile(`^@sourcemaps/[a-z0-9][a-z0-9-]{0,63}$`)
	reApp     = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,63}$`)
	reFile    = regexp.MustCompile(`^[A-Za-z0-9._-]+\.js$`)
	reScheme  = regexp.MustCompile(`^[a-z][a-z0-9+.-]*://[^/]*/`)
	reV8      = regexp.MustCompile(`^\s*at (?:([^()]*?) \()?(https?://[^\s()]+?):(\d+):(\d+)\)?\s*$`)
	reGecko   = regexp.MustCompile(`^\s*([^@\s]*)@(https?://[^\s]+?):(\d+):(\d+)\s*$`)
	rePrefix  = regexp.MustCompile(`^(?:async |new )+`)
)

// ErrNotFound indicates a source map or site version list was not found (HTTP 404).
var ErrNotFound = errors.New("not found")

// Position is one original source position (0-based line and column).
type Position struct {
	Source string
	Line   int
	Column int
	Name   string
}

// SourceMap is a compactly decoded revision-3 source map.
type SourceMap struct {
	sources []string
	names   []string
	lines   [][]int
}

// ParseSourceMap parses a v3 source map from r (bounded by maxBytes).
func ParseSourceMap(r io.Reader, maxBytes int64) (*SourceMap, error) {
	if maxBytes <= 0 {
		maxBytes = 16 * 1024 * 1024
	}
	raw, err := io.ReadAll(io.LimitReader(r, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > maxBytes {
		return nil, fmt.Errorf("source map exceeds %d bytes", maxBytes)
	}
	var doc struct {
		Version    int              `json:"version"`
		SourceRoot string           `json:"sourceRoot"`
		Sources    []string         `json:"sources"`
		Names      []string         `json:"names"`
		Mappings   *string          `json:"mappings"`
		Sections   json.RawMessage  `json:"sections"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	if len(doc.Sections) > 0 && string(doc.Sections) != "null" {
		return nil, errors.New("index map (sections) is not supported")
	}
	if doc.Version != 3 || doc.Mappings == nil {
		return nil, errors.New("not a valid v3 source map")
	}
	if doc.SourceRoot != "" {
		root := doc.SourceRoot
		if !strings.HasSuffix(root, "/") {
			root += "/"
		}
		for i, s := range doc.Sources {
			if s != "" {
				doc.Sources[i] = root + s
			}
		}
	}
	lines, err := decodeVLQ(*doc.Mappings, len(doc.Sources), len(doc.Names))
	if err != nil {
		return nil, err
	}
	return &SourceMap{sources: doc.Sources, names: doc.Names, lines: lines}, nil
}

const vlqFields = 5

func decodeVLQ(mappings string, sourceCount, nameCount int) ([][]int, error) {
	var lines [][]int
	var line []int
	source, origLine, origCol, name := 0, 0, 0, 0
	var seg [vlqFields]int
	i, n := 0, len(mappings)
	for i <= n {
		if i == n || mappings[i] == ';' {
			cp := make([]int, len(line))
			copy(cp, line)
			lines = append(lines, cp)
			line = line[:0]
			i++
			if i > n {
				break
			}
			continue
		}
		if mappings[i] == ',' {
			i++
			continue
		}
		fields := 0
		genCol := 0
		if len(line) >= vlqFields {
			genCol = line[len(line)-vlqFields]
		}
		for i < n && mappings[i] != ',' && mappings[i] != ';' {
			if fields == vlqFields {
				return nil, errors.New("segment with more than five fields")
			}
			val, shift := 0, 0
			for {
				if i >= n {
					return nil, errors.New("truncated VLQ")
				}
				d := base64Digit(mappings[i])
				i++
				if d < 0 || shift > 30 {
					return nil, errors.New("invalid VLQ")
				}
				more := (d & 32) != 0
				val |= (d & 31) << shift
				shift += 5
				if !more {
					break
				}
			}
			if (val & 1) == 1 {
				seg[fields] = -(val >> 1)
			} else {
				seg[fields] = val >> 1
			}
			fields++
		}
		if fields != 1 && fields != 4 && fields != 5 {
			return nil, fmt.Errorf("segment with %d fields", fields)
		}
		genCol += seg[0]
		s, ol, oc, nm := -1, -1, -1, -1
		if fields >= 4 {
			source += seg[1]
			origLine += seg[2]
			origCol += seg[3]
			if source < 0 || source >= sourceCount || origLine < 0 || origCol < 0 {
				return nil, errors.New("segment outside sources")
			}
			s, ol, oc = source, origLine, origCol
		}
		if fields == 5 {
			name += seg[4]
			if name < 0 || name >= nameCount {
				return nil, errors.New("segment outside names")
			}
			nm = name
		}
		line = append(line, genCol, s, ol, oc, nm)
	}
	return lines, nil
}

func base64Digit(c byte) int {
	switch {
	case c >= 'A' && c <= 'Z':
		return int(c - 'A')
	case c >= 'a' && c <= 'z':
		return int(c-'a') + 26
	case c >= '0' && c <= '9':
		return int(c-'0') + 52
	case c == '+':
		return 62
	case c == '/':
		return 63
	default:
		return -1
	}
}

// Lookup finds the original position for a 0-based (line, column).
func (m *SourceMap) Lookup(line, col int) *Position {
	if m == nil || line < 0 || line >= len(m.lines) || col < 0 {
		return nil
	}
	segs := m.lines[line]
	lo, hi, found := 0, len(segs)/vlqFields-1, -1
	for lo <= hi {
		mid := (lo + hi) / 2
		if segs[mid*vlqFields] <= col {
			found = mid
			lo = mid + 1
		} else {
			hi = mid - 1
		}
	}
	if found < 0 {
		return nil
	}
	at := found * vlqFields
	s := segs[at+1]
	if s < 0 || s >= len(m.sources) || m.sources[s] == "" {
		return nil
	}
	nm := ""
	if ni := segs[at+4]; ni >= 0 && ni < len(m.names) {
		nm = m.names[ni]
	}
	return &Position{
		Source: m.sources[s],
		Line:   segs[at+2],
		Column: segs[at+3],
		Name:   nm,
	}
}

// Source fetches source maps and published version lists for @sourcemaps/<app>.
type Source interface {
	Fetch(ctx context.Context, site, version, file string) (*SourceMap, error)
	Versions(ctx context.Context, site string) ([]string, error)
}

// DocsSource fetches source maps from the platform docs store.
type DocsSource struct {
	BaseURL  string
	Client   *http.Client
	MaxBytes int64
}

// Fetch reads GET <BaseURL>/<site>/-/<version>/<file>.map.
func (d *DocsSource) Fetch(ctx context.Context, site, version, file string) (*SourceMap, error) {
	if !reSite.MatchString(site) || !reVersion.MatchString(version) || !reFile.MatchString(file) {
		return nil, ErrNotFound
	}
	url := strings.TrimRight(d.BaseURL, "/") + "/" + site + "/-/" + version + "/" + file + ".map"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := d.httpClient().Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, ErrNotFound
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("docs store answered %d", resp.StatusCode)
	}
	return ParseSourceMap(resp.Body, d.MaxBytes)
}

// Versions reads GET <BaseURL>/<site> and returns versions newest-first.
func (d *DocsSource) Versions(ctx context.Context, site string) ([]string, error) {
	if !reSite.MatchString(site) {
		return nil, ErrNotFound
	}
	url := strings.TrimRight(d.BaseURL, "/") + "/" + site
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := d.httpClient().Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, ErrNotFound
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("docs store answered %d", resp.StatusCode)
	}
	var doc struct {
		Versions []struct {
			Version     string `json:"version"`
			PublishedAt string `json:"publishedAt"`
		} `json:"versions"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4*1024*1024)).Decode(&doc); err != nil {
		return nil, err
	}
	sort.SliceStable(doc.Versions, func(i, j int) bool {
		return doc.Versions[i].PublishedAt > doc.Versions[j].PublishedAt
	})
	var out []string
	for _, v := range doc.Versions {
		if reVersion.MatchString(v.Version) {
			out = append(out, v.Version)
		}
	}
	return out, nil
}

func (d *DocsSource) httpClient() *http.Client {
	if d.Client != nil {
		return d.Client
	}
	return http.DefaultClient
}

// Mapper strips sender-supplied derived attributes and maps eligible browser stacks.
type Mapper struct {
	source        Source
	frames        int
	files         int
	olderVersions int
	budget        time.Duration
	log           *slog.Logger

	mu      sync.Mutex
	maps    map[string]*cachedMap
	vers    map[string]*cachedVersions
}

type cachedMap struct {
	m   *SourceMap
	exp time.Time
}

type cachedVersions struct {
	v   []string
	exp time.Time
}

// NewMapper builds a Mapper; a nil source still strips sender-supplied derived attributes.
func NewMapper(src Source, log *slog.Logger) *Mapper {
	if log == nil {
		log = slog.Default()
	}
	return &Mapper{
		source:        src,
		frames:        10,
		files:         3,
		olderVersions: 3,
		budget:        5 * time.Second,
		log:           log,
		maps:          make(map[string]*cachedMap),
		vers:          make(map[string]*cachedVersions),
	}
}

// Map processes a batch of logs, stripping sender-supplied derived attributes and
// mapping browser error stacks when a source is configured. Never fails ingest.
func (m *Mapper) Map(ctx context.Context, logs []telemetry.StoredLog) []telemetry.StoredLog {
	if len(logs) == 0 {
		return logs
	}
	deadline := time.Now().Add(m.budget)
	out := make([]telemetry.StoredLog, len(logs))
	for i, lg := range logs {
		cleaned := withoutDerived(lg)
		if m != nil && m.source != nil {
			out[i] = m.mapOne(ctx, cleaned, deadline)
		} else {
			out[i] = cleaned
		}
	}
	return out
}

func withoutDerived(lg telemetry.StoredLog) telemetry.StoredLog {
	if lg.Attributes == nil {
		return lg
	}
	_, hasStack := lg.Attributes[MappedStacktrace]
	_, hasLoc := lg.Attributes[MappedLocation]
	if !hasStack && !hasLoc {
		return lg
	}
	cp := make(map[string]string, len(lg.Attributes))
	for k, v := range lg.Attributes {
		if k != MappedStacktrace && k != MappedLocation {
			cp[k] = v
		}
	}
	lg.Attributes = cp
	return lg
}

type stackLine struct {
	text string
	file string
	line int
	col  int
}

func parseBrowserStack(stack string) []stackLine {
	rawLines := strings.Split(strings.ReplaceAll(stack, "\r\n", "\n"), "\n")
	out := make([]stackLine, 0, len(rawLines))
	for _, text := range rawLines {
		sl := stackLine{text: text}
		match := reV8.FindStringSubmatch(text)
		if match == nil {
			match = reGecko.FindStringSubmatch(text)
		}
		if match != nil {
			if file := basenameJS(match[2]); file != "" {
				ln, err1 := strconv.Atoi(match[3])
				cl, err2 := strconv.Atoi(match[4])
				if err1 == nil && err2 == nil {
					sl.file, sl.line, sl.col = file, ln, cl
				}
			}
		}
		out = append(out, sl)
	}
	return out
}

func basenameJS(rawURL string) string {
	p := rawURL
	if i := strings.IndexByte(p, '?'); i >= 0 {
		p = p[:i]
	}
	if i := strings.IndexByte(p, '#'); i >= 0 {
		p = p[:i]
	}
	if i := strings.LastIndexByte(p, '/'); i >= 0 {
		p = p[i+1:]
	}
	if reFile.MatchString(p) {
		return p
	}
	return ""
}

func browserSite(lg telemetry.StoredLog) string {
	if !lg.IsError() || lg.ServiceName == "" {
		return ""
	}
	if _, isWs := lg.ResourceAttributes[telemetry.WorkspaceAttribute]; isWs {
		return ""
	}
	if !strings.HasSuffix(lg.ServiceName, BrowserSuffix) {
		return ""
	}
	app := strings.TrimSuffix(lg.ServiceName, BrowserSuffix)
	if !reApp.MatchString(app) {
		return ""
	}
	return "@sourcemaps/" + app
}

func (m *Mapper) mapOne(ctx context.Context, lg telemetry.StoredLog, deadline time.Time) telemetry.StoredLog {
	site := browserSite(lg)
	if site == "" {
		return lg
	}
	stack := lg.Attributes["exception.stacktrace"]
	ver := lg.ResourceAttributes["service.version"]
	if strings.TrimSpace(stack) == "" || !reVersion.MatchString(ver) {
		return lg
	}
	lines := parseBrowserStack(stack)
	var top []int
	fileOrder := []string{}
	fileMaps := map[string]*SourceMap{}
	for i, ln := range lines {
		if len(top) >= m.frames {
			break
		}
		if ln.file == "" {
			continue
		}
		top = append(top, i)
		if _, exists := fileMaps[ln.file]; !exists && len(fileOrder) < m.files {
			fileMaps[ln.file] = nil
			fileOrder = append(fileOrder, ln.file)
		}
	}
	if len(top) == 0 {
		return lg
	}
	for _, f := range fileOrder {
		fileMaps[f] = m.resolve(ctx, site, ver, f, deadline)
	}
	positions := map[int]*Position{}
	for _, idx := range top {
		ln := lines[idx]
		if sm := fileMaps[ln.file]; sm != nil {
			if pos := sm.Lookup(ln.line-1, ln.col-1); pos != nil {
				positions[idx] = pos
			}
		}
	}
	if len(positions) == 0 {
		return lg
	}
	var b strings.Builder
	for k, ln := range lines {
		if k > 0 {
			b.WriteByte('\n')
		}
		pos := positions[k]
		if pos == nil {
			b.WriteString(ln.text)
			continue
		}
		name := callerName(top, positions, k)
		b.WriteString("    at ")
		if name != "" {
			b.WriteString(name)
			b.WriteString(" (")
		}
		b.WriteString(normaliseSource(pos.Source))
		b.WriteByte(':')
		b.WriteString(strconv.Itoa(pos.Line + 1))
		b.WriteByte(':')
		b.WriteString(strconv.Itoa(pos.Column + 1))
		if name != "" {
			b.WriteByte(')')
		}
	}
	mappedText := b.String()
	if len(mappedText) > maxMappedStacktrace {
		mappedText = mappedText[:maxMappedStacktrace]
	}
	cp := make(map[string]string, len(lg.Attributes)+2)
	for k, v := range lg.Attributes {
		cp[k] = v
	}
	cp[MappedStacktrace] = mappedText
	cp[MappedLocation] = mappedLocation(top, positions)
	lg.Attributes = cp
	return lg
}

func callerName(top []int, positions map[int]*Position, idx int) string {
	for i, t := range top {
		if t == idx && i+1 < len(top) {
			if caller := positions[top[i+1]]; caller != nil && strings.TrimSpace(caller.Name) != "" {
				return caller.Name
			}
			return ""
		}
	}
	return ""
}

func mappedLocation(top []int, positions map[int]*Position) string {
	first := ""
	for _, idx := range top {
		pos := positions[idx]
		if pos == nil {
			continue
		}
		src := normaliseSource(pos.Source)
		name := callerName(top, positions, idx)
		loc := src
		if name != "" {
			loc = src + "#" + name
		}
		if strings.HasPrefix(src, "src/") && !strings.Contains(src, "node_modules/") {
			return loc
		}
		if first == "" {
			first = loc
		}
	}
	return first
}

func normaliseSource(src string) string {
	s := reScheme.ReplaceAllString(src, "")
	for {
		switch {
		case strings.HasPrefix(s, "./"):
			s = s[2:]
		case strings.HasPrefix(s, "../"):
			s = s[3:]
		case strings.HasPrefix(s, "/"):
			s = s[1:]
		default:
			return s
		}
	}
}

func (m *Mapper) resolve(ctx context.Context, site, ver, file string, deadline time.Time) *SourceMap {
	if sm := m.cachedFetch(ctx, site, ver, file, deadline); sm != nil {
		return sm
	}
	if m.olderVersions <= 0 || time.Now().After(deadline) {
		return nil
	}
	vers := m.cachedVersions(ctx, site, deadline)
	idx := -1
	for i, v := range vers {
		if v == ver {
			idx = i
			break
		}
	}
	if idx < 0 {
		return nil
	}
	for i := idx + 1; i < len(vers) && i <= idx+m.olderVersions; i++ {
		if time.Now().After(deadline) {
			return nil
		}
		if sm := m.cachedFetch(ctx, site, vers[i], file, deadline); sm != nil {
			return sm
		}
	}
	return nil
}

func (m *Mapper) cachedFetch(ctx context.Context, site, ver, file string, deadline time.Time) *SourceMap {
	key := site + "|" + ver + "|" + file
	m.mu.Lock()
	if c, ok := m.maps[key]; ok && time.Now().Before(c.exp) {
		m.mu.Unlock()
		return c.m
	}
	m.mu.Unlock()

	if time.Now().After(deadline) {
		return nil
	}
	cctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	sm, err := m.source.Fetch(cctx, site, ver, file)
	ttl := 10 * time.Minute
	if err != nil {
		sm = nil
		ttl = time.Minute
	}
	m.mu.Lock()
	if len(m.maps) > 64 {
		m.maps = make(map[string]*cachedMap)
	}
	m.maps[key] = &cachedMap{m: sm, exp: time.Now().Add(ttl)}
	m.mu.Unlock()
	return sm
}

func (m *Mapper) cachedVersions(ctx context.Context, site string, deadline time.Time) []string {
	m.mu.Lock()
	if c, ok := m.vers[site]; ok && time.Now().Before(c.exp) {
		m.mu.Unlock()
		return c.v
	}
	m.mu.Unlock()
	if time.Now().After(deadline) {
		return nil
	}
	cctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	v, err := m.source.Versions(cctx, site)
	if err != nil {
		return nil
	}
	m.mu.Lock()
	m.vers[site] = &cachedVersions{v: v, exp: time.Now().Add(2 * time.Minute)}
	m.mu.Unlock()
	return v
}
