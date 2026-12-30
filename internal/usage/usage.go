// Package usage keeps what each container uses now, as nodes-control measures
// it on every node (nodes-146): one row per container with whose it is, and one
// per node. A container's row goes a day after its last reading. The history of
// the services' memory stays in package memory.
//
// Two samplers measure the services' containers for a while, qits-system-go and
// nodes-control. Offer keeps their readings apart: only those of the chosen one
// go on to the memory table, the metrics and the rules, so nobody adds both up.
package usage

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-observability-goservice/internal/memory"
	"qits.wohlben.eu/qits-observability-goservice/internal/store"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
)

// The samplers, by the service names their tokens have.
const (
	FromSystem = "qits-system-go"
	FromNodes  = "nodes-control"
)

// What nodes-control sends of a container and of a node.
const (
	OwnerKindAttribute = "qits.owner.kind"
	OwnerIDAttribute   = "qits.owner.id"
	nodeAttribute      = "host.name"
	directionAttribute = "disk.io.direction"

	CPUMetric      = "container.cpu.time"
	DiskMetric     = "container.disk.io"
	usageMetric    = "container.memory.usage"
	fileMetric     = "container.memory.file"
	inUseMetric    = "container.memory.in_use"
	anonHighMetric = "container.memory.anon.highest"
	useHighMetric  = "container.memory.in_use.highest"

	nodeCoresMetric = "node.cpu.cores"
	nodeCPUMetric   = "node.cpu.time"
	nodeTotalMetric = "node.memory.total"
	nodeUsedMetric  = "node.memory.used"
	nodeDiskMetric  = "node.disk.io"
)

// The kinds of owners.
const (
	Deployment = "deployment"
	Unknown    = "unknown"
)

// Kinds are all of them.
var Kinds = []string{Deployment, "workspace", "release", "other", Unknown}

const (
	// keptFor is how long a container is kept after its last reading.
	keptFor = 24 * time.Hour
	// freshFor is how old the last reading of a running container may be. An
	// older one is no use of now: its node or its agent is away.
	freshFor = 5 * time.Minute
)

// Store keeps the readings.
type Store struct {
	q    *store.Queries
	now  func() time.Time
	log  *slog.Logger
	from string
}

// New makes a Store that lets the readings of the sampler from go on.
func New(pool *db.Pool, from string, now func() time.Time, log *slog.Logger) (*Store, error) {
	if from != FromSystem && from != FromNodes {
		return nil, fmt.Errorf("QITS_OBSERVABILITY_MEMORY_FROM is %s or %s, not %q", FromSystem, FromNodes, from)
	}
	if now == nil {
		now = time.Now
	}
	if log == nil {
		log = slog.Default()
	}
	return &Store{q: store.New(pool), now: now, log: log, from: from}, nil
}

// Offer keeps what sender has read of containers and nodes, and answers the
// points for everybody else: without the readings of the sampler that is not
// chosen, of containers that are no deployment's, and of what only this store has.
func (s *Store) Offer(ctx context.Context, sender string, points []telemetry.MetricPoint) ([]telemetry.MetricPoint, error) {
	if s == nil || sender != FromSystem && sender != FromNodes {
		return points, nil
	}
	of := func(p telemetry.MetricPoint) string { return p.ResourceAttributes[memory.ContainerIDAttribute] }
	if sender == FromNodes {
		if err := s.keep(ctx, points); err != nil {
			return nil, err
		}
	}
	return slices.DeleteFunc(slices.Clone(points), func(p telemetry.MetricPoint) bool {
		switch {
		case of(p) == "":
			return false // the sampler's own
		case sender != s.from:
			return true
		case sender == FromSystem:
			return false
		}
		return p.ResourceAttributes[OwnerKindAttribute] != Deployment || !shared[p.Name]
	}), nil
}

// shared are the metrics that qits-system-go sends too.
var shared = map[string]bool{usageMetric: true, fileMetric: true, memory.PeakMetric: true, memory.LimitMetric: true, memory.AnonMetric: true, memory.EventsMetric: true}

func (s *Store) keep(ctx context.Context, points []telemetry.MetricPoint) error {
	// The last reading of a run that ended and the first of the next one can be in one report: they are two rows of figures, taken in one after the other.
	type run struct {
		id      string
		at      int64
		running bool
	}
	containers, nodes := map[run]*store.UpsertContainerUsageParams{}, map[string]*store.UpsertNodeUsageParams{}
	for _, p := range points {
		if math.IsNaN(p.Value) || p.Value < 0 || p.Value > math.MaxInt64/2 {
			continue
		}
		at := time.Unix(0, p.EpochNanos).UTC()
		if p.EpochNanos <= 0 {
			at = time.UnixMilli(p.ReceivedAtMillis).UTC()
		}
		attrs, v := p.ResourceAttributes, int64(p.Value)
		id, node := attrs[memory.ContainerIDAttribute], attrs[nodeAttribute]
		if id == "" {
			if node != "" {
				keepNode(nodes, node, at, p, v)
			}
			continue
		}
		of := run{id, at.UnixNano(), attrs["container.state"] == "running"}
		c := containers[of]
		if c == nil {
			kind, owner := attrs[OwnerKindAttribute], attrs[OwnerIDAttribute]
			if !slices.Contains(Kinds, kind) || owner == "" {
				kind, owner = Unknown, attrs["container.name"]
			}
			c = &store.UpsertContainerUsageParams{ContainerID: id, OwnerKind: kind, OwnerID: owner, Node: node, Name: attrs["container.name"],
				Version: attrs[memory.VersionAttribute], Running: of.running, FirstSeen: at}
			containers[of] = c
		}
		switch p.Name {
		case usageMetric:
			c.UsageBytes = &v
		case memory.AnonMetric:
			c.AnonBytes = &v
		case fileMetric:
			c.FileBytes = &v
		case inUseMetric:
			c.InUseBytes = &v
		case memory.LimitMetric:
			c.LimitBytes = &v
		case memory.PeakMetric:
			c.PeakBytes = &v
		case anonHighMetric:
			c.AnonPeakBytes = &v
		case useHighMetric:
			c.InUsePeakBytes = &v
		case memory.EventsMetric:
			switch p.Attributes[memory.EventAttribute] {
			case "oom_kill":
				c.OomKills = v
			case "max":
				c.LimitHits = v
			case "oom":
				c.OomEvents = v
			}
		case CPUMetric:
			c.CpuSeconds = &p.Value
		case DiskMetric:
			if p.Attributes[directionAttribute] == "read" {
				c.DiskReadBytes = &v
			} else {
				c.DiskWriteBytes = &v
			}
		}
	}
	var failed error
	note := func(_ int, err error) {
		if err != nil && failed == nil {
			failed = err
		}
	}
	// In one order, so that two reports never wait for each other's rows.
	if len(containers) > 0 {
		rows := make([]store.UpsertContainerUsageParams, 0, len(containers))
		for _, of := range slices.SortedFunc(maps.Keys(containers), func(a, b run) int {
			return cmp.Or(strings.Compare(a.id, b.id), cmp.Compare(a.at, b.at))
		}) {
			rows = append(rows, *containers[of])
		}
		s.q.UpsertContainerUsage(ctx, rows).Exec(note)
	}
	if len(nodes) > 0 {
		rows := make([]store.UpsertNodeUsageParams, 0, len(nodes))
		for _, name := range slices.Sorted(maps.Keys(nodes)) {
			rows = append(rows, *nodes[name])
		}
		s.q.UpsertNodeUsage(ctx, rows).Exec(note)
	}
	return failed
}

func keepNode(nodes map[string]*store.UpsertNodeUsageParams, node string, at time.Time, p telemetry.MetricPoint, v int64) {
	set := func() *store.UpsertNodeUsageParams {
		if nodes[node] == nil {
			nodes[node] = &store.UpsertNodeUsageParams{Node: node, SeenAt: at}
		}
		return nodes[node]
	}
	switch p.Name {
	case nodeCoresMetric:
		set().Cores = &v
	case nodeCPUMetric:
		set().CpuSeconds = &p.Value
	case nodeTotalMetric:
		set().MemoryTotalBytes = &v
	case nodeUsedMetric:
		set().MemoryUsedBytes = &v
	case nodeDiskMetric:
		if p.Attributes[directionAttribute] == "read" {
			set().DiskReadBytes = &v
		} else {
			set().DiskWriteBytes = &v
		}
	}
}

// Figures are those of one container, or the sum of several: what runs now is
// added up, a peak is the highest of one container, kills and hits are of all.
type Figures struct {
	Running int
	// Silent run too as far as is known, but were not heard of for a while. Their amounts are in no sum.
	Silent                                                      int
	UsageBytes, AnonBytes, InUseBytes, LimitBytes               *int64
	PeakBytes, AnonPeakBytes, InUsePeakBytes                    *int64
	OOMKills, LimitHits, OOMEvents                              int64
	CPUSeconds, CPUCores                                        *float64
	DiskReadBytes, DiskWriteBytes                               *int64
	unlimited, noUsage, noAnon, noInUse, noCPU, noRead, noWrite bool
}

// State is what is known of a container now.
type State string

const (
	Running State = "running"
	// Silent is a container that ran at its last reading, on a node that was not heard of since either: the node may only be away.
	Silent State = "silent"
	Ended  State = "ended"
)

// stateOf tells a container that is silent from one that ended. A node reports all its containers at once, so one that is missing in later reports of its
// node has ended, whether its end was reported or not.
func stateOf(running bool, seen, node, now time.Time) State {
	switch {
	case !running:
		return Ended
	case now.Sub(seen) <= freshFor:
		return Running
	case node.Sub(seen) > freshFor:
		return Ended
	}
	return Silent
}

// Container is one of them.
type Container struct {
	ID, Name, Node, Version string
	OwnerKind, OwnerID      string
	FirstSeen, SeenAt       time.Time
	State                   State
	Figures
}

// Owner is what containers belong to.
type Owner struct {
	Kind, ID string
	Figures
	Containers []Container
	// Versions are the sums of a deployment's versions, the newest first; empty for other kinds.
	Versions []Version
}

// Version is what the containers of one version use.
type Version struct {
	Version string // "" when nothing says it
	Figures
	since time.Time
}

// Node is a machine: what it uses itself, and the sum of its containers.
type Node struct {
	Name                          string
	SeenAt                        *time.Time
	Cores                         *int64
	CPUSeconds, CPUCores          *float64
	MemoryTotal, MemoryUsed       *int64
	DiskReadBytes, DiskWriteBytes *int64
	Containers                    Figures
}

// Report is the answer of getContainerUsage.
type Report struct {
	At time.Time
	// Measured is when a node last reported, of any kind of container, nil when none did for a day: then an owner without containers says nothing.
	Measured *time.Time
	Owners   []Owner
	Nodes    []Node
	Total    Figures
}

// Query selects what a Report has. The zero value is all deployments.
type Query struct {
	Kind, ID string
	// All also tells of what is not a deployment's.
	All bool
}

// Read is the use of now, and of the containers that ended within a day.
func (s *Store) Read(ctx context.Context, q Query) (Report, error) {
	now := s.now().UTC()
	out := Report{At: now, Owners: []Owner{}, Nodes: []Node{}}
	rows, err := s.q.ListContainerUsage(ctx, store.ListContainerUsageParams{Kind: filled(q.Kind), ID: filled(q.ID), AllKinds: q.All})
	if err != nil {
		return out, err
	}
	machines, err := s.q.ListNodeUsage(ctx)
	if err != nil {
		return out, err
	}
	heard := map[string]time.Time{}
	for _, m := range machines {
		heard[m.Node] = m.SeenAt
		if now.Sub(m.SeenAt) <= keptFor && (out.Measured == nil || m.SeenAt.After(*out.Measured)) {
			out.Measured = &m.SeenAt
		}
	}
	perNode := map[string]*Figures{}
	for _, r := range rows {
		if now.Sub(r.SeenAt) > keptFor {
			continue
		}
		c := Container{ID: r.ContainerID, Name: r.Name, Node: r.Node, Version: r.Version, OwnerKind: r.OwnerKind, OwnerID: r.OwnerID, FirstSeen: r.FirstSeen, SeenAt: r.SeenAt,
			Figures: Figures{UsageBytes: r.UsageBytes, AnonBytes: r.AnonBytes, InUseBytes: r.InUseBytes, LimitBytes: r.LimitBytes, PeakBytes: r.PeakBytes,
				AnonPeakBytes: r.AnonPeakBytes, InUsePeakBytes: r.InUsePeakBytes, OOMKills: r.OomKills, LimitHits: r.LimitHits, OOMEvents: r.OomEvents,
				CPUSeconds: r.CpuSeconds, CPUCores: r.CpuCores, DiskReadBytes: r.DiskReadBytes, DiskWriteBytes: r.DiskWriteBytes}}
		switch c.State = stateOf(r.Running, r.SeenAt, heard[r.Node], now); c.State {
		case Running:
			c.Running = 1
		case Silent:
			c.Silent = 1
		}
		if n := len(out.Owners); n == 0 || out.Owners[n-1].Kind != r.OwnerKind || out.Owners[n-1].ID != r.OwnerID {
			out.Owners = append(out.Owners, Owner{Kind: r.OwnerKind, ID: r.OwnerID})
		}
		owner := &out.Owners[len(out.Owners)-1]
		owner.Containers = append(owner.Containers, c)
		if perNode[r.Node] == nil {
			perNode[r.Node] = &Figures{}
		}
		sums := []*Figures{&owner.Figures, perNode[r.Node], &out.Total}
		if r.OwnerKind == Deployment {
			sums = append(sums, owner.version(r.Version, r.FirstSeen))
		}
		for _, sum := range sums {
			sum.add(c.Figures)
		}
	}
	for _, o := range out.Owners {
		slices.SortFunc(o.Versions, func(a, b Version) int { return cmp.Or(b.since.Compare(a.since), strings.Compare(b.Version, a.Version)) })
	}
	for _, m := range machines {
		sum := perNode[m.Node]
		if sum == nil || now.Sub(m.SeenAt) > freshFor {
			continue
		}
		out.Nodes = append(out.Nodes, Node{Name: m.Node, SeenAt: &m.SeenAt, Cores: m.Cores, CPUSeconds: m.CpuSeconds, CPUCores: m.CpuCores, MemoryTotal: m.MemoryTotalBytes,
			MemoryUsed: m.MemoryUsedBytes, DiskReadBytes: m.DiskReadBytes, DiskWriteBytes: m.DiskWriteBytes, Containers: *sum})
		delete(perNode, m.Node)
	}
	for _, name := range slices.Sorted(maps.Keys(perNode)) {
		out.Nodes = append(out.Nodes, Node{Name: name, Containers: *perNode[name]})
	}
	return out, nil
}

// version is the sum of one of its versions.
func (o *Owner) version(name string, since time.Time) *Figures {
	i := slices.IndexFunc(o.Versions, func(v Version) bool { return v.Version == name })
	if i < 0 {
		i, o.Versions = len(o.Versions), append(o.Versions, Version{Version: name})
	}
	v := &o.Versions[i]
	if since.After(v.since) {
		v.since = since
	}
	return &v.Figures
}

func filled(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// add adds one container. A sum with a part that is not known is not known:
// a smaller number would look like the whole.
func (f *Figures) add(c Figures) {
	f.Silent += c.Silent
	if c.Running > 0 {
		f.Running++
		f.UsageBytes = plus(f.UsageBytes, c.UsageBytes, &f.noUsage)
		f.AnonBytes = plus(f.AnonBytes, c.AnonBytes, &f.noAnon)
		f.InUseBytes = plus(f.InUseBytes, c.InUseBytes, &f.noInUse)
		f.LimitBytes = plus(f.LimitBytes, c.LimitBytes, &f.unlimited)
		f.CPUSeconds = plus(f.CPUSeconds, c.CPUSeconds, &f.noCPU)
		f.DiskReadBytes, f.DiskWriteBytes = plus(f.DiskReadBytes, c.DiskReadBytes, &f.noRead), plus(f.DiskWriteBytes, c.DiskWriteBytes, &f.noWrite)
		// A container that was read once has none yet: a new one would hide the sum for a minute.
		f.CPUCores = known(f.CPUCores, c.CPUCores)
	}
	f.PeakBytes, f.AnonPeakBytes, f.InUsePeakBytes = higher(f.PeakBytes, c.PeakBytes), higher(f.AnonPeakBytes, c.AnonPeakBytes), higher(f.InUsePeakBytes, c.InUsePeakBytes)
	f.OOMKills, f.LimitHits, f.OOMEvents = f.OOMKills+c.OOMKills, f.LimitHits+c.LimitHits, f.OOMEvents+c.OOMEvents
}

func plus[N int64 | float64](sum, part *N, missing *bool) *N {
	if *missing = *missing || part == nil; *missing {
		return nil
	}
	return known(sum, part)
}

// known adds what is known.
func known[N int64 | float64](sum, part *N) *N {
	if part == nil {
		return sum
	}
	total := *part
	if sum != nil {
		total += *sum
	}
	return &total
}

func higher(a, b *int64) *int64 {
	if a == nil || b != nil && *b > *a {
		return b
	}
	return a
}

// Prune deletes what was last read more than a day ago.
func (s *Store) Prune(ctx context.Context) error {
	before := s.now().UTC().Add(-keptFor)
	if _, err := s.q.DeleteContainerUsageBefore(ctx, before); err != nil {
		return err
	}
	_, err := s.q.DeleteNodeUsageBefore(ctx, before)
	return err
}

// Clear deletes everything (tests).
func (s *Store) Clear(ctx context.Context) error { return s.q.ClearUsage(ctx) }
