package sourcemap

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
)

const (
	testSite = "@sourcemaps/qits-landing"
	b64      = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
)

// --- fixtures (port of TestMaps.java) ---------------------------------------

type seg struct{ col, source, line, origCol, name int }

func vlq(value int) string {
	v := value << 1
	if value < 0 {
		v = (-value)<<1 | 1
	}
	var out strings.Builder
	for {
		digit := v & 31
		v >>= 5
		if v > 0 {
			digit |= 32
		}
		out.WriteByte(b64[digit])
		if v == 0 {
			break
		}
	}
	return out.String()
}

func mappingsOf(lines [][]seg) string {
	var out strings.Builder
	source, line, column, name := 0, 0, 0, 0
	for l, segs := range lines {
		if l > 0 {
			out.WriteByte(';')
		}
		generated := 0
		for i, s := range segs {
			if i > 0 {
				out.WriteByte(',')
			}
			out.WriteString(vlq(s.col - generated))
			generated = s.col
			out.WriteString(vlq(s.source - source))
			out.WriteString(vlq(s.line - line))
			out.WriteString(vlq(s.origCol - column))
			source, line, column = s.source, s.line, s.origCol
			if s.name >= 0 {
				out.WriteString(vlq(s.name - name))
				name = s.name
			}
		}
	}
	return out.String()
}

func quoted(vals []string) string {
	q := make([]string, len(vals))
	for i, v := range vals {
		q[i] = `"` + v + `"`
	}
	return strings.Join(q, ",")
}

func jsonOf(sources, names []string, mappings string) string {
	return `{"version":3,"file":"main-ABC.js","sources":[` + quoted(sources) +
		`],"sourcesContent":["a huge source the reader must skip"],"names":[` + quoted(names) +
		`],"mappings":"` + mappings + `"}`
}

func fixture() string {
	return jsonOf(
		[]string{"webpack:///./src/app/x.page.ts", "node_modules/@angular/core/fesm2022/core.mjs"},
		[]string{"save", "handle"},
		mappingsOf([][]seg{
			{{0, 0, 10, 2, -1}, {20, 0, 20, 4, 0}, {40, 1, 5, 0, 1}},
			{{3, 0, 30, 0, -1}},
		}))
}

func parse(t *testing.T, doc string) *SourceMap {
	t.Helper()
	m, err := ParseSourceMap(strings.NewReader(doc), 0)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	return m
}

// --- SourceMapTest -----------------------------------------------------------

func TestLookupMapsToLastSegmentAtOrBefore(t *testing.T) {
	m := parse(t, fixture())
	cases := []struct {
		line, col int
		want      *Position
	}{
		{0, 0, &Position{"webpack:///./src/app/x.page.ts", 10, 2, ""}},
		{0, 19, &Position{"webpack:///./src/app/x.page.ts", 10, 2, ""}},
		{0, 25, &Position{"webpack:///./src/app/x.page.ts", 20, 4, "save"}},
		{0, 400, &Position{"node_modules/@angular/core/fesm2022/core.mjs", 5, 0, "handle"}},
		{1, 3, &Position{"webpack:///./src/app/x.page.ts", 30, 0, ""}},
		{1, 2, nil},
		{2, 0, nil},
		{-1, 0, nil},
		{0, -1, nil},
	}
	for _, c := range cases {
		got := m.Lookup(c.line, c.col)
		if (got == nil) != (c.want == nil) || (got != nil && *got != *c.want) {
			t.Errorf("Lookup(%d,%d) = %+v, want %+v", c.line, c.col, got, c.want)
		}
	}
	var nilMap *SourceMap
	if nilMap.Lookup(0, 0) != nil {
		t.Error("nil map must not resolve")
	}
}

func TestSourceRootIsJoined(t *testing.T) {
	doc := strings.Replace(fixture(), `{"version":3,`, `{"version":3,"sourceRoot":"root","sourcesX":[],`, 1)
	if got := parse(t, doc).Lookup(0, 0).Source; got != "root/webpack:///./src/app/x.page.ts" {
		t.Errorf("source = %q", got)
	}
	doc = strings.Replace(fixture(), `{"version":3,`, `{"version":3,"sourceRoot":"r/","sourcesX":[],`, 1)
	if got := parse(t, doc).Lookup(0, 0).Source; got != "r/webpack:///./src/app/x.page.ts" {
		t.Errorf("source = %q", got)
	}
}

func TestUnreadableMaps(t *testing.T) {
	cases := map[string]string{
		"array":          `[]`,
		"version 2":      `{"version":2,"mappings":""}`,
		"no mappings":    `{"version":3,"sources":[]}`,
		"sections":       `{"version":3,"sections":[],"mappings":""}`,
		"bad digit":      `{"version":3,"sources":["a"],"names":[],"mappings":"A!"}`,
		"two fields":     `{"version":3,"sources":["a"],"names":[],"mappings":"AC"}`,
		"source outside": `{"version":3,"sources":["a"],"names":[],"mappings":"ACAA"}`,
		"neg line":       `{"version":3,"sources":["a"],"names":[],"mappings":"AADA"}`,
		"neg column":     `{"version":3,"sources":["a"],"names":[],"mappings":"AAAD"}`,
		"name outside":   `{"version":3,"sources":["a"],"names":["n"],"mappings":"AAAAC"}`,
		"neg name":       `{"version":3,"sources":["a"],"names":["n"],"mappings":"AAAAD"}`,
		"six fields":     `{"version":3,"sources":["a"],"names":["n"],"mappings":"AAAAAA"}`,
		"truncated":      `{"version":3,"sources":["a"],"names":[],"mappings":"g"}`,
		"too long vlq":   `{"version":3,"sources":["a"],"names":[],"mappings":"gggggggggg"}`,
		"truncated json": `{"version":3,`,
	}
	for name, doc := range cases {
		if _, err := ParseSourceMap(strings.NewReader(doc), 0); err == nil {
			t.Errorf("%s: want error", name)
		}
	}
}

func TestSectionsNullIsAccepted(t *testing.T) {
	parse(t, `{"version":3,"sections":null,"sources":[],"names":[],"mappings":""}`)
}

func TestVLQRoundTrip(t *testing.T) {
	mp := mappingsOf([][]seg{{{1000, 0, 123456, 77, -1}}, {}, {{5, 0, 3, 1, -1}}})
	m := parse(t, jsonOf([]string{"a.ts"}, nil, mp))
	if got := m.Lookup(0, 1000); got == nil || got.Line != 123456 {
		t.Errorf("line 0: %+v", got)
	}
	if m.Lookup(1, 10) != nil {
		t.Error("empty line must not resolve")
	}
	if got := m.Lookup(2, 5); got == nil || got.Line != 3 {
		t.Errorf("line 2: %+v", got)
	}
}

func TestOneFieldSegmentHasNoSource(t *testing.T) {
	m := parse(t, jsonOf([]string{"a.ts"}, nil, "A,CAAA"))
	if m.Lookup(0, 0) != nil {
		t.Error("a segment without a source maps nowhere")
	}
	if m.Lookup(0, 1) == nil {
		t.Error("the following segment maps")
	}
	// an unnamed source slot and a name index outside names
	m = parse(t, jsonOf([]string{""}, nil, "AAAA"))
	if m.Lookup(0, 0) != nil {
		t.Error("empty source name must not resolve")
	}
}

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errors.New("boom") }

func TestParseSourceMapBounds(t *testing.T) {
	if _, err := ParseSourceMap(errReader{}, 10); err == nil {
		t.Error("read error must surface")
	}
	if _, err := ParseSourceMap(strings.NewReader(fixture()), 10); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Errorf("want size error, got %v", err)
	}
	if _, err := ParseSourceMap(strings.NewReader(fixture()), int64(len(fixture()))); err != nil {
		t.Errorf("exact size must pass: %v", err)
	}
}

// --- BrowserStackTest --------------------------------------------------------

func TestParseV8Frames(t *testing.T) {
	lines := parseBrowserStack("TypeError: Cannot read properties of undefined (reading 'x')\r\n" +
		"    at Xe.save (https://qits.example/chunk--PJIe9Ye.js:1:2345)\n" +
		"    at https://qits.example/main-VSPTXLVR.js:75:10\n" +
		"    at async Object.load (https://qits.example/chunk-A_b.js?v=1:3:4)\n" +
		"    at new Foo (https://qits.example/x/y/chunk-B.js#frag:5:6)\n" +
		"    at Array.forEach (<anonymous>)\n" +
		"    at chrome-extension://abc/content.js:1:1")
	if len(lines) != 7 {
		t.Fatalf("lines = %d", len(lines))
	}
	if lines[0].file != "" {
		t.Error("header is not a frame")
	}
	if l := lines[1]; l.file != "chunk--PJIe9Ye.js" || l.line != 1 || l.col != 2345 {
		t.Errorf("frame 1: %+v", l)
	}
	if l := lines[2]; l.file != "main-VSPTXLVR.js" || l.line != 75 || l.col != 10 {
		t.Errorf("frame 2: %+v", l)
	}
	if lines[3].file != "chunk-A_b.js" || lines[4].file != "chunk-B.js" {
		t.Errorf("query/fragment not stripped: %q %q", lines[3].file, lines[4].file)
	}
	if lines[5].file != "" || lines[6].file != "" {
		t.Error("non-http frames must not be frames")
	}
}

func TestParseGeckoFrames(t *testing.T) {
	lines := parseBrowserStack("save@https://qits.example/chunk-X.js:1:20\n@https://qits.example/main-Y.js:2:3\n")
	if lines[0].file != "chunk-X.js" || lines[0].col != 20 {
		t.Errorf("%+v", lines[0])
	}
	if lines[1].file != "main-Y.js" || lines[1].line != 2 {
		t.Errorf("%+v", lines[1])
	}
	if lines[2].file != "" {
		t.Error("trailing empty line is no frame")
	}
}

func TestOnlyBundleBasenameIsAFile(t *testing.T) {
	for _, u := range []string{"https://evil.example/../../etc/passwd", "https://h/page.html", "https://h/a%2Fb.js"} {
		if got := basenameJS(u); got != "" {
			t.Errorf("basenameJS(%q) = %q", u, got)
		}
	}
	if got := basenameJS("https://h/a/b/chunk-1.js?x#y"); got != "chunk-1.js" {
		t.Errorf("got %q", got)
	}
	if got := basenameJS("noslash.js#x"); got != "noslash.js" {
		t.Errorf("got %q", got)
	}
	if l := parseBrowserStack("    at f (https://h/a b.js:1:1)"); l[0].file != "" {
		t.Error("space in url is not a frame")
	}
	if l := parseBrowserStack(""); len(l) != 1 || l[0].file != "" {
		t.Errorf("empty: %+v", l)
	}
	// numbers that overflow int are not frames
	if l := parseBrowserStack("    at f (https://h/a.js:99999999999999999999:1)"); l[0].file != "" {
		t.Error("overflowing line must not parse")
	}
}

func TestNormaliseSource(t *testing.T) {
	for in, want := range map[string]string{
		"webpack:///./src/app/a.ts": "src/app/a.ts",
		"../../../src/app/a.ts":     "src/app/a.ts",
		"/src/app/a.ts":             "src/app/a.ts",
		"./node_modules/x/y.mjs":    "node_modules/x/y.mjs",
		"src/a.ts":                  "src/a.ts",
	} {
		if got := normaliseSource(in); got != want {
			t.Errorf("normaliseSource(%q) = %q, want %q", in, got, want)
		}
	}
}

// --- FakeSource.java ---------------------------------------------------------

type fakeSource struct {
	mu      sync.Mutex
	maps    map[string]string
	version map[string][]string
	fetched []string
	failing bool
	hold    chan struct{}
}

func newFake() *fakeSource {
	return &fakeSource{maps: map[string]string{}, version: map[string][]string{}}
}

func (f *fakeSource) put(site, v, file, doc string) *fakeSource {
	f.maps[site+"|"+v+"|"+file] = doc
	return f
}

func (f *fakeSource) fetchedList() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.fetched...)
}

func (f *fakeSource) Fetch(ctx context.Context, site, v, file string) (*SourceMap, error) {
	f.mu.Lock()
	f.fetched = append(f.fetched, site+"|"+v+"|"+file)
	failing, hold := f.failing, f.hold
	doc, ok := f.maps[site+"|"+v+"|"+file]
	f.mu.Unlock()
	if hold != nil {
		select {
		case <-hold:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if failing {
		return nil, errors.New("the docs store is down")
	}
	if !ok {
		return nil, ErrNotFound
	}
	return ParseSourceMap(strings.NewReader(doc), 0)
}

func (f *fakeSource) Versions(_ context.Context, site string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fetched = append(f.fetched, "versions|"+site)
	if f.failing {
		return nil, errors.New("the docs store is down")
	}
	l, ok := f.version[site]
	if !ok {
		return nil, ErrNotFound
	}
	return l, nil
}

// --- BrowserStackMapperTest --------------------------------------------------

const stack = "TypeError: boom\n" +
	"    at Xe (https://qits.example/main-ABC.js:1:5)\n" +
	"    at Ye.run (https://qits.example/main-ABC.js:1:25)\n" +
	"    at ze (https://qits.example/main-ABC.js:1:45)\n" +
	"    at Array.forEach (<anonymous>)"

func mkLog(service, version, st string, severity int32) telemetry.StoredLog {
	attrs := map[string]string{"exception.type": "TypeError"}
	if st != "" {
		attrs["exception.stacktrace"] = st
	}
	res := map[string]string{"service.name": service}
	if version != "" {
		res["service.version"] = version
	}
	return telemetry.StoredLog{SeverityNumber: severity, SeverityText: "ERROR", Body: "boom",
		ServiceName: service, Attributes: attrs, ResourceAttributes: res}
}

func mapOne(m *Mapper, lg telemetry.StoredLog) telemetry.StoredLog {
	return m.Map(context.Background(), []telemetry.StoredLog{lg})[0]
}

func TestMapsABrowserErrorsFrames(t *testing.T) {
	src := newFake().put(testSite, "2026.1127.1", "main-ABC.js", fixture())
	out := mapOne(NewMapper(src, nil), mkLog("qits-landing-browser", "2026.1127.1", stack, 17))
	want := "TypeError: boom\n" +
		"    at save (src/app/x.page.ts:11:3)\n" +
		"    at handle (src/app/x.page.ts:21:5)\n" +
		"    at node_modules/@angular/core/fesm2022/core.mjs:6:1\n" +
		"    at Array.forEach (<anonymous>)"
	if got := out.Attributes[MappedStacktrace]; got != want {
		t.Errorf("mapped:\n%s\nwant:\n%s", got, want)
	}
	if out.Attributes["exception.stacktrace"] != stack {
		t.Error("original must be kept")
	}
	if got := src.fetchedList(); len(got) != 1 || got[0] != testSite+"|2026.1127.1|main-ABC.js" {
		t.Errorf("fetched %v", got)
	}
}

func TestFileMissingAtVersionFoundInOlderOne(t *testing.T) {
	src := newFake()
	src.version[testSite] = []string{"v4", "v3", "v2", "v1"}
	src.put(testSite, "v2", "main-ABC.js", fixture())
	out := mapOne(NewMapper(src, nil), mkLog("qits-landing-browser", "v4", stack, 17))
	if !strings.Contains(out.Attributes[MappedStacktrace], "src/app/x.page.ts:11:3") {
		t.Errorf("not mapped: %v", out.Attributes)
	}
}

func TestOnlyThreeOlderVersionsAreAsked(t *testing.T) {
	src := newFake()
	src.version[testSite] = []string{"v5", "v4", "v3", "v2", "v1"}
	src.put(testSite, "v1", "main-ABC.js", fixture())
	out := mapOne(NewMapper(src, nil), mkLog("qits-landing-browser", "v5", stack, 17))
	if _, ok := out.Attributes[MappedStacktrace]; ok {
		t.Error("v1 is four versions back: must not be asked")
	}
}

func TestOlderVersionLookupGivesUp(t *testing.T) {
	// reported version absent from the list
	src := newFake()
	src.version[testSite] = []string{"v9", "v8"}
	out := mapOne(NewMapper(src, nil), mkLog("qits-landing-browser", "v1", stack, 17))
	if _, ok := out.Attributes[MappedStacktrace]; ok {
		t.Error("unlisted version must not map")
	}
	// versions endpoint failing
	src2 := newFake()
	src2.failing = true
	out = mapOne(NewMapper(src2, nil), mkLog("qits-landing-browser", "v1", stack, 17))
	if _, ok := out.Attributes[MappedStacktrace]; ok {
		t.Error("failing source must not map")
	}
	// older versions disabled
	src3 := newFake()
	src3.version[testSite] = []string{"v2", "v1"}
	m := NewMapper(src3, nil)
	m.olderVersions = 0
	mapOne(m, mkLog("qits-landing-browser", "v1", stack, 17))
	for _, f := range src3.fetchedList() {
		if strings.HasPrefix(f, "versions|") {
			t.Error("versions must not be asked when disabled")
		}
	}
}

func TestWhatCannotBeMappedIsLeftAsItCame(t *testing.T) {
	m := NewMapper(newFake(), nil)
	logs := []telemetry.StoredLog{
		mkLog("qits-landing-browser", "v1", stack, 17),
		mkLog("qits-landing", "v1", stack, 17),
		mkLog("qits-landing-browser", "v1", stack, 13),
		mkLog("qits-landing-browser", "", stack, 17),
		mkLog("qits-landing-browser", "v1/../x", stack, 17),
		mkLog("qits-landing-browser", "v1", "", 17),
		mkLog("qits-landing-browser", "v1", "   ", 17),
		mkLog("qits-landing-browser", "v1", "Error: x\n    at <anonymous>", 17),
		mkLog("Qits-Landing-browser", "v1", stack, 17),
		mkLog("", "v1", stack, 17),
	}
	logs[6].Attributes["exception.stacktrace"] = "   "
	for i, lg := range m.Map(context.Background(), logs) {
		if _, ok := lg.Attributes[MappedStacktrace]; ok {
			t.Errorf("log %d was mapped", i)
		}
		if _, ok := lg.Attributes[MappedLocation]; ok {
			t.Errorf("log %d has a location", i)
		}
	}
	if got := m.Map(context.Background(), nil); got != nil {
		t.Error("empty batch comes back as it is")
	}
}

func TestWorkspaceLogIsNotMapped(t *testing.T) {
	src := newFake().put(testSite, "v1", "main-ABC.js", fixture())
	lg := mkLog("qits-landing-browser", "v1", stack, 17)
	lg.ResourceAttributes[telemetry.WorkspaceAttribute] = "w"
	if _, ok := mapOne(NewMapper(src, nil), lg).Attributes[MappedStacktrace]; ok {
		t.Error("workspace log mapped")
	}
}

func TestIngestWaitsAtMostTheBudget(t *testing.T) {
	src := newFake().put(testSite, "v1", "main-ABC.js", fixture())
	src.hold = make(chan struct{})
	defer close(src.hold)
	m := NewMapper(src, nil)
	m.budget = 100 * time.Millisecond
	lg := mkLog("qits-landing-browser", "v1", stack, 17)
	start := time.Now()
	out := m.Map(context.Background(), []telemetry.StoredLog{lg, lg, lg})
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("took %v", took)
	}
	if _, ok := out[0].Attributes[MappedStacktrace]; ok {
		t.Error("timed out: as it came")
	}
}

func TestMappedStackIsCut(t *testing.T) {
	var sb strings.Builder
	sb.WriteString("TypeError: boom")
	for i := 0; i < 3000; i++ {
		sb.WriteString("\n    at Xe (https://qits.example/main-ABC.js:1:5)")
	}
	src := newFake().put(testSite, "v1", "main-ABC.js", fixture())
	out := mapOne(NewMapper(src, nil), mkLog("qits-landing-browser", "v1", sb.String(), 17))
	if got := len(out.Attributes[MappedStacktrace]); got != maxMappedStacktrace {
		t.Errorf("len = %d", got)
	}
}

func TestOnlyTopFramesAndFilesAreMapped(t *testing.T) {
	var sb strings.Builder
	sb.WriteString("Error: x")
	for i := 0; i < 12; i++ {
		fmt.Fprintf(&sb, "\n    at f (https://h/c%d.js:1:5)", i)
	}
	src := newFake()
	for i := 0; i < 12; i++ {
		src.put(testSite, "v1", "c"+strconv.Itoa(i)+".js", fixture())
	}
	m := NewMapper(src, nil)
	m.olderVersions = 0
	mapOne(m, mkLog("qits-landing-browser", "v1", sb.String(), 17))
	if got := len(src.fetchedList()); got != 3 {
		t.Errorf("fetched %d files, want 3", got)
	}
}

func locationOf(t *testing.T, st string) string {
	t.Helper()
	src := newFake().put(testSite, "v1", "main-ABC.js", fixture())
	return mapOne(NewMapper(src, nil), mkLog("qits-landing-browser", "v1", st, 17)).Attributes[MappedLocation]
}

func TestMappedLocation(t *testing.T) {
	if got := locationOf(t, stack); got != "src/app/x.page.ts#save" {
		t.Errorf("got %q", got)
	}
	in := "TypeError: boom\n    at a (https://q/main-ABC.js:1:45)\n    at b (https://q/main-ABC.js:1:5)\n    at c (https://q/main-ABC.js:1:25)"
	if got := locationOf(t, in); got != "src/app/x.page.ts#save" {
		t.Errorf("in-app wins: %q", got)
	}
	if got := locationOf(t, "TypeError: boom\n    at a (https://q/main-ABC.js:1:45)"); got != "node_modules/@angular/core/fesm2022/core.mjs" {
		t.Errorf("vendor only: %q", got)
	}
	if got := locationOf(t, "TypeError: boom\n    at a (https://q/main-ABC.js:1:5)"); got != "src/app/x.page.ts" {
		t.Errorf("unknown function: %q", got)
	}
	if got := mappedLocation(nil, nil); got != "" {
		t.Errorf("nothing: %q", got)
	}
}

func TestSameCodeInLaterReleaseHasSameLocation(t *testing.T) {
	src := newFake().put(testSite, "v1", "main-ABC.js", fixture()).put(testSite, "v2", "main-DEF.js", fixture())
	m := NewMapper(src, nil)
	first := mapOne(m, mkLog("qits-landing-browser", "v1", stack, 17))
	later := mapOne(m, mkLog("qits-landing-browser", "v2", strings.ReplaceAll(stack, "main-ABC", "main-DEF"), 17))
	if first.Attributes[MappedLocation] == "" || first.Attributes[MappedLocation] != later.Attributes[MappedLocation] {
		t.Errorf("%q vs %q", first.Attributes[MappedLocation], later.Attributes[MappedLocation])
	}
}

func TestSendersDerivedAttributesAreDropped(t *testing.T) {
	forge := func(lg telemetry.StoredLog) telemetry.StoredLog {
		lg.Attributes[MappedLocation] = "src/app/evil.ts#steer"
		lg.Attributes[MappedStacktrace] = "forged"
		return lg
	}
	logs := []telemetry.StoredLog{
		forge(mkLog("qits-ci", "v1", "java.lang.X: y\n\tat a.B.c(B.java:1)", 17)),
		forge(mkLog("qits-landing-browser", "v1", stack, 17)),
	}
	// no source: still stripped
	for _, mp := range []*Mapper{NewMapper(nil, nil), NewMapper(newFake(), nil)} {
		for _, lg := range mp.Map(context.Background(), logs) {
			if _, ok := lg.Attributes[MappedLocation]; ok {
				t.Error("location survived")
			}
			if _, ok := lg.Attributes[MappedStacktrace]; ok {
				t.Error("stacktrace survived")
			}
			if lg.Attributes["exception.type"] != "TypeError" {
				t.Error("other attributes must survive")
			}
		}
	}
	if logs[0].Attributes[MappedLocation] == "" {
		t.Error("input must not be mutated")
	}
}

func TestSendersCopyIsReplacedByDerivedOne(t *testing.T) {
	src := newFake().put(testSite, "v1", "main-ABC.js", fixture())
	lg := mkLog("qits-landing-browser", "v1", stack, 17)
	lg.Attributes[MappedLocation] = "src/app/evil.ts#steer"
	if got := mapOne(NewMapper(src, nil), lg).Attributes[MappedLocation]; got != "src/app/x.page.ts#save" {
		t.Errorf("got %q", got)
	}
}

func TestWithoutDerivedLeavesCleanLogsAlone(t *testing.T) {
	lg := mkLog("a", "v1", "", 1)
	if got := withoutDerived(lg); len(got.Attributes) != len(lg.Attributes) {
		t.Error("changed")
	}
	if got := withoutDerived(telemetry.StoredLog{}); got.Attributes != nil {
		t.Error("nil attrs stay nil")
	}
	lg.Attributes[MappedLocation] = "x"
	if _, ok := withoutDerived(lg).Attributes[MappedLocation]; ok {
		t.Error("not stripped")
	}
}

// --- SourceMapCacheTest ------------------------------------------------------

func TestMapIsFetchedOnceAndHeld(t *testing.T) {
	src := newFake().put(testSite, "v1", "main-A.js", fixture())
	m := NewMapper(src, nil)
	dl := time.Now().Add(time.Minute)
	for i := 0; i < 2; i++ {
		if m.cachedFetch(context.Background(), testSite, "v1", "main-A.js", dl) == nil {
			t.Fatal("expected map")
		}
	}
	if n := len(src.fetchedList()); n != 1 {
		t.Errorf("fetches = %d", n)
	}
}

func TestMissingMapAndFailureTTLs(t *testing.T) {
	src := newFake()
	m := NewMapper(src, nil)
	dl := time.Now().Add(time.Minute)
	ctx := context.Background()
	if m.cachedFetch(ctx, testSite, "v1", "a.js", dl) != nil || m.cachedFetch(ctx, testSite, "v1", "a.js", dl) != nil {
		t.Fatal("missing map must be nil")
	}
	if n := len(src.fetchedList()); n != 1 {
		t.Errorf("the miss is remembered: fetches = %d", n)
	}
	// expire the entry; a now-published map is found
	m.mu.Lock()
	m.maps[testSite+"|v1|a.js"].exp = time.Now().Add(-time.Second)
	m.mu.Unlock()
	src.put(testSite, "v1", "a.js", fixture())
	if m.cachedFetch(ctx, testSite, "v1", "a.js", dl) == nil {
		t.Error("asked again after expiry")
	}
	// failure cached for a minute only
	src.failing = true
	if m.cachedFetch(ctx, testSite, "v2", "a.js", dl) != nil {
		t.Fatal("failure must be nil")
	}
	m.mu.Lock()
	ttl := time.Until(m.maps[testSite+"|v2|a.js"].exp)
	m.mu.Unlock()
	if ttl > time.Minute || ttl < 50*time.Second {
		t.Errorf("failure ttl = %v", ttl)
	}
	// deadline passed: no fetch
	before := len(src.fetchedList())
	if m.cachedFetch(ctx, testSite, "v3", "a.js", time.Now().Add(-time.Second)) != nil || len(src.fetchedList()) != before {
		t.Error("expired deadline must not fetch")
	}
}

func TestCacheIsResetWhenFull(t *testing.T) {
	src := newFake()
	m := NewMapper(src, nil)
	dl := time.Now().Add(time.Minute)
	for i := 0; i < 70; i++ {
		m.cachedFetch(context.Background(), testSite, "v1", fmt.Sprintf("f%d.js", i), dl)
	}
	m.mu.Lock()
	n := len(m.maps)
	m.mu.Unlock()
	if n > 66 {
		t.Errorf("cache grew to %d", n)
	}
}

func TestCallerWaitsOnlyUntilDeadline(t *testing.T) {
	src := newFake().put(testSite, "v1", "main-A.js", fixture())
	src.hold = make(chan struct{})
	m := NewMapper(src, nil)
	start := time.Now()
	if m.cachedFetch(context.Background(), testSite, "v1", "main-A.js", start.Add(50*time.Millisecond)) != nil {
		t.Error("held fetch must time out")
	}
	if time.Since(start) > 2*time.Second {
		t.Error("waited past the deadline")
	}
	close(src.hold)
}

func TestVersionsAreCached(t *testing.T) {
	src := newFake()
	src.version[testSite] = []string{"v3", "v2", "v1"}
	m := NewMapper(src, nil)
	dl := time.Now().Add(time.Minute)
	ctx := context.Background()
	if got := m.cachedVersions(ctx, testSite, dl); len(got) != 3 || got[0] != "v3" {
		t.Errorf("got %v", got)
	}
	m.cachedVersions(ctx, testSite, dl)
	if n := len(src.fetchedList()); n != 1 {
		t.Errorf("fetches = %d", n)
	}
	m.mu.Lock()
	m.vers[testSite].exp = time.Now().Add(-time.Second)
	m.mu.Unlock()
	m.cachedVersions(ctx, testSite, dl)
	if n := len(src.fetchedList()); n != 2 {
		t.Errorf("after expiry fetches = %d", n)
	}
	if m.cachedVersions(ctx, "@sourcemaps/other", time.Now().Add(-time.Second)) != nil {
		t.Error("expired deadline must not ask")
	}
}

func TestResolveStopsWhenDeadlinePasses(t *testing.T) {
	src := newFake()
	src.version[testSite] = []string{"v2", "v1"}
	m := NewMapper(src, nil)
	// deadline already past: after the failed first fetch attempt, nothing else is asked
	if m.resolve(context.Background(), testSite, "v2", "a.js", time.Now().Add(-time.Second)) != nil {
		t.Error("want nil")
	}
	if len(src.fetchedList()) != 0 {
		t.Errorf("fetched %v", src.fetchedList())
	}
	// deadline passes between versions
	m2 := NewMapper(&slowSource{inner: src}, nil)
	src.put(testSite, "v1", "a.js", fixture())
	if m2.resolve(context.Background(), testSite, "v2", "a.js", time.Now().Add(150*time.Millisecond)) != nil {
		t.Error("want nil once the budget is spent")
	}
}

type slowSource struct{ inner *fakeSource }

func (s *slowSource) Fetch(ctx context.Context, site, v, file string) (*SourceMap, error) {
	time.Sleep(200 * time.Millisecond)
	return s.inner.Fetch(ctx, site, v, file)
}
func (s *slowSource) Versions(ctx context.Context, site string) ([]string, error) {
	return s.inner.Versions(ctx, site)
}

// --- DocsSourceMapSourceTest -------------------------------------------------

func docsServer(t *testing.T, asked *[]string) *httptest.Server {
	t.Helper()
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		*asked = append(*asked, r.URL.EscapedPath())
		mu.Unlock()
		p := r.URL.Path
		switch {
		case strings.HasSuffix(p, "/@sourcemaps/qits-landing/-/v1/main-ABC.js.map"):
			io.WriteString(w, fixture())
		case strings.HasSuffix(p, "/@sourcemaps/qits-landing/-/v1/big.js.map"):
			io.WriteString(w, `{"version":3,"x":"`+strings.Repeat("a", 5000)+`"}`)
		case strings.HasSuffix(p, "/@sourcemaps/qits-landing/-/v1/down.js.map"):
			w.WriteHeader(503)
		case strings.HasSuffix(p, "/@sourcemaps/qits-landing/versions-bad"):
			io.WriteString(w, "{")
		case strings.HasSuffix(p, "/@sourcemaps/qits-landing"):
			io.WriteString(w, `{"name":"@sourcemaps/qits-landing","versions":[`+
				`{"version":"v1","publishedAt":"2026-11-27T09:00:00Z"},`+
				`{"version":"v3","publishedAt":"2026-11-27T11:00:00Z"},`+
				`{"version":"../x","publishedAt":"2026-11-27T12:00:00Z"},`+
				`{"version":"v2","publishedAt":"2026-11-27T10:00:00Z"}]}`)
		case strings.HasSuffix(p, "/@sourcemaps/qits-down"):
			w.WriteHeader(500)
		case strings.HasSuffix(p, "/@sourcemaps/qits-badjson"):
			io.WriteString(w, "{")
		default:
			http.Error(w, "not found", 404)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestDocsFetchReadsSiteVersionFile(t *testing.T) {
	var asked []string
	srv := docsServer(t, &asked)
	d := &DocsSource{BaseURL: srv.URL + "/artifacts/docs/docs/", Client: srv.Client(), MaxBytes: 4096}
	m, err := d.Fetch(context.Background(), testSite, "v1", "main-ABC.js")
	if err != nil {
		t.Fatal(err)
	}
	if got := m.Lookup(0, 25); got == nil || got.Name != "save" {
		t.Errorf("lookup: %+v", got)
	}
	if len(asked) != 1 || asked[0] != "/artifacts/docs/docs/@sourcemaps/qits-landing/-/v1/main-ABC.js.map" {
		t.Errorf("asked %v", asked)
	}
}

func TestDocsFetchFailureModes(t *testing.T) {
	var asked []string
	srv := docsServer(t, &asked)
	d := &DocsSource{BaseURL: srv.URL + "/artifacts/docs/docs"}
	ctx := context.Background()
	if _, err := d.Fetch(ctx, testSite, "v1", "other.js"); !errors.Is(err, ErrNotFound) {
		t.Errorf("404: %v", err)
	}
	if _, err := d.Fetch(ctx, testSite, "v1", "down.js"); err == nil || errors.Is(err, ErrNotFound) {
		t.Errorf("503: %v", err)
	}
	d.MaxBytes = 4096
	if _, err := d.Fetch(ctx, testSite, "v1", "big.js"); err == nil || errors.Is(err, ErrNotFound) {
		t.Errorf("over cap: %v", err)
	}
	n := len(asked)
	for _, c := range [][3]string{
		{testSite, "../v1", "main-ABC.js"},
		{"@routes/qits-landing", "v1", "main-ABC.js"},
		{testSite, "v1", "a/b.js"},
	} {
		if _, err := d.Fetch(ctx, c[0], c[1], c[2]); !errors.Is(err, ErrNotFound) {
			t.Errorf("%v: %v", c, err)
		}
	}
	if len(asked) != n {
		t.Errorf("invalid coordinates were requested: %v", asked[n:])
	}
}

func TestDocsRequestAndTransportErrors(t *testing.T) {
	ctx := context.Background()
	bad := &DocsSource{BaseURL: "http://127.0.0.1:1/\x7f"}
	if _, err := bad.Fetch(ctx, testSite, "v1", "a.js"); err == nil {
		t.Error("fetch: bad url")
	}
	if _, err := bad.Versions(ctx, testSite); err == nil {
		t.Error("versions: bad url")
	}
	var asked []string
	srv := docsServer(t, &asked)
	url := srv.URL
	srv.Close()
	down := &DocsSource{BaseURL: url}
	if _, err := down.Fetch(ctx, testSite, "v1", "a.js"); err == nil {
		t.Error("fetch: closed server")
	}
	if _, err := down.Versions(ctx, testSite); err == nil {
		t.Error("versions: closed server")
	}
}

func TestDocsVersions(t *testing.T) {
	var asked []string
	srv := docsServer(t, &asked)
	d := &DocsSource{BaseURL: srv.URL + "/artifacts/docs/docs", Client: srv.Client()}
	ctx := context.Background()
	got, err := d.Versions(ctx, testSite)
	if err != nil || strings.Join(got, ",") != "v3,v2,v1" {
		t.Errorf("got %v, %v", got, err)
	}
	if _, err := d.Versions(ctx, "@sourcemaps/qits-other"); !errors.Is(err, ErrNotFound) {
		t.Errorf("404: %v", err)
	}
	if _, err := d.Versions(ctx, "@sourcemaps/qits-down"); err == nil || errors.Is(err, ErrNotFound) {
		t.Errorf("500: %v", err)
	}
	if _, err := d.Versions(ctx, "@sourcemaps/qits-badjson"); err == nil {
		t.Error("bad json")
	}
	if _, err := d.Versions(ctx, "@routes/x"); !errors.Is(err, ErrNotFound) {
		t.Errorf("invalid site: %v", err)
	}
}
