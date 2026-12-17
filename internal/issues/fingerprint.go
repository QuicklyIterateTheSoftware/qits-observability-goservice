// Package issues implements error log fingerprinting, in-memory batch
// aggregation, durable PostgreSQL storage, and ErrorIssueOpened /
// ErrorIssueRegressed event publishing via qits-eventstream-golib.
package issues

import (
	"crypto/sha256"
	"encoding/hex"
	"regexp"
	"strings"

	"qits.wohlben.eu/qits-observability-goservice/internal/sourcemap"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
)

const (
	MaxMessageLength      = 200
	MaxSampleMessage      = 1000
	MaxSampleStacktrace   = 16384
	DefaultInAppPrefix    = "eu.wohlben.qits."
)

var (
	reFingerprint   = regexp.MustCompile(`^[0-9a-f]{32}$`)
	reFrame         = regexp.MustCompile(`(?m)^\s*at ([\w$.]+)\.([\w$<>]+)\(`)
	reLambda        = regexp.MustCompile(`^lambda\$(.+)\$\d+$`)
	reGenerated     = regexp.MustCompile(`\$\$.*$`)
	reProxy         = regexp.MustCompile(`(_Subclass|_ClientProxy)+$`)
	reHashSuffix    = regexp.MustCompile(`_[A-Za-z0-9_-]{20,}.*$`)
	reAnonSuffix    = regexp.MustCompile(`(\$\d+)+$`)
	reUUID          = regexp.MustCompile(`[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}`)
	reHexRun        = regexp.MustCompile(`[0-9a-fA-F]{8,}`)
	reQuoted        = regexp.MustCompile(`'[^']*'|"[^"]*"`)
	reDigits        = regexp.MustCompile(`\d+`)
	reWhitespace    = regexp.MustCompile(`\s+`)
)

// Fingerprint holds the 32-hex fingerprint and the normalized parts that produced it.
type Fingerprint struct {
	Hash     string
	Type     string
	Location string
	Message  string
}

// Fingerprinter stamps qits.error.fingerprint on platform ERROR logs.
type Fingerprinter struct {
	inAppPrefixes []string
}

// NewFingerprinter creates a Fingerprinter with in-app class prefixes.
func NewFingerprinter(prefixes []string) *Fingerprinter {
	var clean []string
	for _, p := range prefixes {
		if t := strings.TrimSpace(p); t != "" {
			clean = append(clean, t)
		}
	}
	if len(clean) == 0 {
		clean = []string{DefaultInAppPrefix}
	}
	return &Fingerprinter{inAppPrefixes: clean}
}

// IsFingerprint reports whether value is 32 lower-case hex characters.
func IsFingerprint(value string) bool {
	return reFingerprint.MatchString(value)
}

// Feeds reports whether log feeds an error issue: ERROR/FATAL, named service, no workspace.
func (f *Fingerprinter) Feeds(lg telemetry.StoredLog) bool {
	if !lg.IsError() || strings.TrimSpace(lg.ServiceName) == "" {
		return false
	}
	if _, hasWs := lg.ResourceAttributes[telemetry.WorkspaceAttribute]; hasWs {
		return false
	}
	return true
}

// Compute computes the deterministic fingerprint and parts for lg.
func (f *Fingerprinter) Compute(lg telemetry.StoredLog) Fingerprint {
	typ := lg.Attributes["exception.type"]
	loc := f.location(lg.Attributes)
	msg := ""
	if typ == "" || loc == "" {
		msg = NormaliseMessage(lg.Body)
	}
	input := lg.ServiceName + "\n" + typ + "\n" + loc + "\n" + msg
	sum := sha256.Sum256([]byte(input))
	return Fingerprint{
		Hash:     hex.EncodeToString(sum[:16]),
		Type:     typ,
		Location: loc,
		Message:  msg,
	}
}

// Stamp copies logs that feed error issues, adding qits.error.fingerprint.
func (f *Fingerprinter) Stamp(logs []telemetry.StoredLog) []telemetry.StoredLog {
	if len(logs) == 0 {
		return logs
	}
	out := make([]telemetry.StoredLog, len(logs))
	for i, lg := range logs {
		if !f.Feeds(lg) {
			out[i] = lg
			continue
		}
		fp := f.Compute(lg)
		cp := make(map[string]string, len(lg.Attributes)+1)
		for k, v := range lg.Attributes {
			cp[k] = v
		}
		cp[telemetry.FingerprintAttribute] = fp.Hash
		lg.Attributes = cp
		out[i] = lg
	}
	return out
}

func (f *Fingerprinter) location(attrs map[string]string) string {
	if mapped := strings.TrimSpace(attrs[sourcemap.MappedLocation]); mapped != "" {
		return attrs[sourcemap.MappedLocation]
	}
	if stack := attrs["exception.stacktrace"]; stack != "" {
		matches := reFrame.FindAllStringSubmatch(stack, -1)
		firstFrame := ""
		for _, m := range matches {
			cls, method := m[1], m[2]
			norm := normaliseFrame(cls, method)
			if f.isInApp(cls) {
				return norm
			}
			if firstFrame == "" {
				firstFrame = norm
			}
		}
		if firstFrame != "" {
			return firstFrame
		}
	}
	if fn := attrs["code.function.name"]; strings.TrimSpace(fn) != "" && fn != "null.null" {
		return fn
	}
	if ns := attrs["code.namespace"]; strings.TrimSpace(ns) != "" {
		return ns
	}
	return attrs["bridge.name"]
}

func (f *Fingerprinter) isInApp(className string) bool {
	for _, p := range f.inAppPrefixes {
		if strings.HasPrefix(className, p) {
			return true
		}
	}
	return false
}

func normaliseFrame(className, method string) string {
	m := method
	if lm := reLambda.FindStringSubmatch(method); lm != nil {
		m = lm[1]
	}
	dot := strings.LastIndexByte(className, '.')
	pkg, simple := "", className
	if dot >= 0 {
		pkg = className[:dot+1]
		simple = className[dot+1:]
	}
	simple = reGenerated.ReplaceAllString(simple, "")
	simple = reProxy.ReplaceAllString(simple, "")
	simple = reHashSuffix.ReplaceAllString(simple, "")
	simple = reAnonSuffix.ReplaceAllString(simple, "")
	return pkg + simple + "." + m
}

// NormaliseMessage replaces UUIDs, hex runs, quoted strings, digits, collapses whitespace, and caps length.
func NormaliseMessage(body string) string {
	if body == "" {
		return ""
	}
	t := reUUID.ReplaceAllString(body, "<uuid>")
	t = reHexRun.ReplaceAllString(t, "<hex>")
	t = reQuoted.ReplaceAllString(t, "<s>")
	t = reDigits.ReplaceAllString(t, "<n>")
	t = strings.TrimSpace(reWhitespace.ReplaceAllString(t, " "))
	if len(t) > MaxMessageLength {
		return t[:MaxMessageLength]
	}
	return t
}
