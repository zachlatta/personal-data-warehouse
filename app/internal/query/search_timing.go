package query

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/logsafe"
)

// slowSearchThreshold is C6's line. A search slower than this is a question
// about the host as much as the query: was the long pole CPU-bound on an idle
// box, or waiting on pages? The answer is only knowable at the time of the
// request, so the request records it.
const slowSearchThreshold = 2 * time.Second

// exactLegGrace is how long the hybrid literal leg may run on after the
// lexical and semantic legs have both answered before it is cut. Rare
// identifiers answer in ~50-150ms and are never cut; tightening from 750ms to
// 350ms stops slow common-word trigram scans from pushing 1.3-1.6s searches
// over C6's two-second target.
const exactLegGrace = 350 * time.Millisecond

// exactLegDeadline is how long after a hybrid search starts its literal leg may
// run, however early the other legs answered; the grace above is the floor
// past their answer. C6's target is 2,000ms and the fuse after the legs took
// p90 162ms (p50 80ms) over the week to 2026-12-21, so 1,500ms leaves the
// fused answer inside it. Over 2026-11-25..12-10, when the grace was 750ms and
// few legs were cut, 88% of the literal legs that answered did so within
// 1,500ms (81% within 1,200ms, 74% within 1,000ms). With the grace alone, 1,160
// of 3,575 real hybrid searches in the week to 2026-12-21 cut the leg, 1,020
// of them before the others' answer plus the grace reached 1,500ms.
const exactLegDeadline = 1500 * time.Millisecond

// hybridTimings is where a hybrid search spent its wall clock. Embedding
// overlaps with the lexical and exact legs, and semantic starts as soon as the
// vector returns, so wall time is roughly max(embed+semantic, lexical, exact)+fuse;
// naming the slowest one says which to fix.
type hybridTimings struct {
	Embed    time.Duration
	Lexical  time.Duration
	Exact    time.Duration
	Semantic time.Duration
	Fuse     time.Duration
	// DegradedLegs names the legs the fused answer went without: "exact"
	// when the literal leg was cut at its grace or deadline, or any leg that hit
	// the statement timeout.
	DegradedLegs []string
	// rankedReads measures the lexical leg's disk reading on a slow search.
	rankedReads *rankedReadsProbe
}

// slowestLeg names the longest of the embedding wait and the three legs. The
// literal leg counts only up to exactLegDeadline. Its grace period starts
// when the other legs answer, so a cut can make it look slower than the leg
// the search waited for.
func (t hybridTimings) slowestLeg() string {
	leg, longest := "lexical", t.Lexical
	for _, other := range []struct {
		name string
		took time.Duration
	}{{"embed", t.Embed}, {"exact", min(t.Exact, exactLegDeadline)}, {"semantic", t.Semantic}} {
		if other.took > longest {
			leg, longest = other.name, other.took
		}
	}
	return leg
}

func (t hybridTimings) logAttrs() []any {
	return []any{
		"embed_ms", t.Embed.Milliseconds(),
		"lexical_ms", t.Lexical.Milliseconds(),
		"exact_ms", t.Exact.Milliseconds(),
		"semantic_ms", t.Semantic.Milliseconds(),
		"fuse_ms", t.Fuse.Milliseconds(),
		"slowest_leg", t.slowestLeg(),
		"degraded_legs", strings.Join(t.DegradedLegs, ","),
	}
}

// hostSample is one reading of the PSI averages and load the kernel already
// keeps, so a slow search can say whether the host was saturated.
type hostSample struct {
	gauges []hostGauge
	load   float64
	loadOK bool
}

func sampleHost(read func(string) ([]byte, error)) hostSample {
	if read == nil {
		return hostSample{}
	}
	gauges, load, loadOK := readHostGauges(read)
	return hostSample{gauges, load, loadOK}
}

// slowSearchHost samples the host as a slow search ends. Its log line and its
// stored timing both wait for the ranked leg's counters, by when the pressure
// may be another's, so they share this one. Nil for a normal search, which
// reads nothing here.
func (s *Service) slowSearchHost(duration time.Duration) *hostSample {
	if s.slowSearchThreshold <= 0 || duration < s.slowSearchThreshold {
		return nil
	}
	sample := sampleHost(s.readHostFile)
	return &sample
}

// logAttrs leaves an unreadable value out rather than reporting zero, because
// zero pressure reads as an idle host, which is the verdict that matters most.
func (h hostSample) logAttrs() []any {
	attrs := []any{"cpu_count", runtime.NumCPU()}
	for _, gauge := range h.gauges {
		attrs = append(attrs, gauge.name, gauge.value)
	}
	if h.loadOK {
		attrs = append(attrs, "load_1m", h.load)
	}
	return attrs
}

type hostGauge struct {
	name  string
	value float64
}

// readHostGauges parses /proc/pressure/{cpu,io} avg10 lines (cpu_some_avg10,
// io_full_avg10, ...) and the 1-minute load. Unreadable values are absent.
func readHostGauges(read func(string) ([]byte, error)) ([]hostGauge, float64, bool) {
	var gauges []hostGauge
	for _, source := range []struct{ path, prefix string }{
		{"/proc/pressure/cpu", "cpu"},
		{"/proc/pressure/io", "io"},
	} {
		raw, err := read(source.path)
		if err != nil {
			continue
		}
		for _, line := range strings.Split(string(raw), "\n") {
			fields := strings.Fields(line)
			if len(fields) < 2 || (fields[0] != "some" && fields[0] != "full") {
				continue
			}
			value, ok := strings.CutPrefix(fields[1], "avg10=")
			if !ok {
				continue
			}
			if parsed, err := strconv.ParseFloat(value, 64); err == nil {
				gauges = append(gauges, hostGauge{source.prefix + "_" + fields[0] + "_avg10", parsed})
			}
		}
	}
	if raw, err := read("/proc/loadavg"); err == nil {
		if fields := strings.Fields(string(raw)); len(fields) > 0 {
			if parsed, err := strconv.ParseFloat(fields[0], 64); err == nil {
				return gauges, parsed, true
			}
		}
	}
	return gauges, 0, false
}

// HostPressure is the host's saturation at one moment, as stored beside a
// search's timings. -1 is unmeasured: 0 would read as an idle host.
type HostPressure struct {
	IOFullAvg10  float64
	CPUSomeAvg10 float64
	Load1m       float64
	CPUCount     int
}

// SampleHostPressure reads the same PSI and load gauges the slow-search log
// carries. read is os.ReadFile in production.
func SampleHostPressure(read func(string) ([]byte, error)) HostPressure {
	return sampleHost(read).pressure()
}

func (h hostSample) pressure() HostPressure {
	p := HostPressure{IOFullAvg10: -1, CPUSomeAvg10: -1, Load1m: -1, CPUCount: runtime.NumCPU()}
	for _, gauge := range h.gauges {
		switch gauge.name {
		case "io_full_avg10":
			p.IOFullAvg10 = gauge.value
		case "cpu_some_avg10":
			p.CPUSomeAvg10 = gauge.value
		}
	}
	if h.loadOK {
		p.Load1m = h.load
	}
	return p
}

// SearchTiming is one answered search as ops.search_request_timings stores
// it: how long, which leg, from which surface and client, and whether a scope
// was given. Never the query text or the scope's values -- a query can be
// private, and the timing is the evidence C6 needs.
type SearchTiming struct {
	OccurredAt    time.Time
	RequestID     string
	Surface       string
	Client        string
	Mode          string
	Status        string
	HasPriorities bool
	HasSources    bool
	Rows          int
	Duration      time.Duration
	// Hybrid is false for keyword and exact searches. Those are one leg each
	// (lexical, exact): the search's own duration is that leg's timing and
	// the other legs are stored as -1. See LegMillis.
	Hybrid     bool
	Embed      time.Duration
	Lexical    time.Duration
	Exact      time.Duration
	Semantic   time.Duration
	Fuse       time.Duration
	SlowestLeg string
	// What the ranked leg of a slow hybrid search read from outside
	// Postgres's cache, and its processes' summed wait for it; -1 when
	// unmeasured, which every search under slowSearchThreshold is. See
	// search_ranked_reads.go.
	LexicalBlocksRead     int64
	LexicalReadWaitMillis int64
	// Pressure is the host's pressure when a search over slowSearchThreshold
	// ended, the same sample its slow-search line carries. Nil on a faster
	// search, whose recorder samples for itself.
	Pressure *HostPressure
	// DegradedLegs is the comma-separated legs the answer went without
	// ("exact" when the literal leg was cut); empty when all three answered.
	DegradedLegs string
	// ErrorSQLState is the 5-character Postgres SQLSTATE on failed searches
	// (e.g. "53300", "57014"); empty on ok or non-Postgres errors.
	ErrorSQLState string
}

// LegMillis is one leg's timing as stored, -1 for a leg the search did not
// run. A hybrid search measured all of them; a keyword search ran only the
// lexical leg and an exact search only the exact one. Leaving those
// single-leg searches unmeasured hid 267 slow exact searches in a week
// (2026-11-23) as "unmeasured" in search_request_latency's leg mix.
func (t SearchTiming) LegMillis(leg string) int64 {
	var d time.Duration
	switch leg {
	case "embed":
		d = t.Embed
	case "lexical":
		d = t.Lexical
	case "exact":
		d = t.Exact
	case "semantic":
		d = t.Semantic
	case "fuse":
		d = t.Fuse
	default:
		return -1
	}
	if t.Hybrid || singleSearchLeg(t.Mode) == leg {
		return d.Milliseconds()
	}
	return -1
}

// singleSearchLeg names the one leg a non-hybrid mode runs.
func singleSearchLeg(mode string) string {
	switch mode {
	case SearchModeExact:
		return "exact"
	case SearchModeKeyword:
		return "lexical"
	}
	return ""
}

// TimingRecorder receives every search the service ran, after the response
// is built. Record must return at once and never fail the search: the
// production recorder queues the timing for a background writer and drops it
// when the queue is full.
type TimingRecorder interface {
	Record(SearchTiming)
}

type searchSurfaceKey struct{}

// WithSearchSurface marks the entry point a request came through ("mcp" or
// "api"), so a stored timing can tell agents on MCP from the CLI and web app.
func WithSearchSurface(ctx context.Context, surface string) context.Context {
	return context.WithValue(ctx, searchSurfaceKey{}, surface)
}

func searchSurfaceFrom(ctx context.Context) string {
	surface, _ := ctx.Value(searchSurfaceKey{}).(string)
	return surface
}

// recordSearch hands the finished search to the recorder. A recorder that
// panics is logged and swallowed: a timing is never worth a search.
func (s *Service) recordSearch(ctx context.Context, req SearchRequest, resp SearchResponse, status string, err error, duration time.Duration, timings *hybridTimings, host *hostSample) {
	if s.timingRecorder == nil {
		return
	}
	timing := SearchTiming{
		OccurredAt:    time.Now().UTC(),
		Surface:       searchSurfaceFrom(ctx),
		Client:        pdwauth.ClientNameFromContext(ctx),
		Mode:          resp.Mode,
		Status:        status,
		HasPriorities: len(req.Priorities) > 0,
		HasSources:    len(req.Sources) > 0,
		Rows:          resp.TotalRows,
		Duration:      duration,
		ErrorSQLState: logsafe.SQLState(err),
	}
	if host != nil {
		pressure := host.pressure()
		timing.Pressure = &pressure
	}
	if timings != nil {
		timing.Hybrid = true
		timing.Embed, timing.Lexical, timing.Exact = timings.Embed, timings.Lexical, timings.Exact
		timing.Semantic, timing.Fuse = timings.Semantic, timings.Fuse
		timing.SlowestLeg = timings.slowestLeg()
		timing.DegradedLegs = strings.Join(timings.DegradedLegs, ",")
	} else if leg := singleSearchLeg(resp.Mode); leg != "" {
		timing.SlowestLeg = leg
		if leg == "exact" {
			timing.Exact = duration
		} else {
			timing.Lexical = duration
		}
	}
	timings.whenRankedReadsMeasured(func(reads rankedReads) {
		defer func() {
			if recovered := recover(); recovered != nil {
				s.logger.WarnContext(ctx, "search timing recorder panicked", slog.Any("panic", recovered))
			}
		}()
		timing.LexicalBlocksRead, timing.LexicalReadWaitMillis = reads.Blocks, reads.WaitMillis
		s.timingRecorder.Record(timing)
	})
}

// whenRankedReadsMeasured is whenMeasured for a search that may have had no
// hybrid legs at all.
func (t *hybridTimings) whenRankedReadsMeasured(use func(rankedReads)) {
	if t == nil {
		use(unmeasuredReads)
		return
	}
	t.rankedReads.whenMeasured(use)
}

// searchFallback is why hybrid mode answered with less than every leg: told is
// the caller's text, which may repeat an error; reason is one of a few fixed
// words and err's class, which are what a log line carries.
type searchFallback struct {
	told   string
	reason string
	err    error
}

func (f searchFallback) logAttrs() []any {
	attrs := []any{"fallback_reason", f.reason}
	var refused *embeddingsStatusError
	if errors.As(f.err, &refused) {
		return append(attrs, "fallback_error_class", fmt.Sprintf("http_%d", refused.status))
	}
	if f.err != nil {
		attrs = append(attrs, "fallback_error_class", logsafe.ErrorClass(f.err))
	}
	return attrs
}

func (s *Service) logSearchCompleted(ctx context.Context, resp SearchResponse, fallback searchFallback, duration time.Duration, timings *hybridTimings, host *hostSample) {
	attrs := []any{"query_chars", utf8.RuneCountInString(resp.Query), "mode", resp.Mode}
	attrs = append(attrs, fallback.logAttrs()...)
	attrs = append(attrs, "rows", resp.TotalRows, "duration", duration)
	if timings != nil {
		attrs = append(attrs, timings.logAttrs()...)
	}
	s.logger.InfoContext(ctx, "search completed", attrs...)
	if host == nil {
		return
	}
	slow := append([]any{"duration_ms", duration.Milliseconds()}, attrs...)
	slow = append(slow, host.logAttrs()...)
	timings.whenRankedReadsMeasured(func(reads rankedReads) {
		s.logger.WarnContext(ctx, "slow search", append(slow,
			"lexical_blocks_read", reads.Blocks, "lexical_read_wait_ms", reads.WaitMillis)...)
	})
}
