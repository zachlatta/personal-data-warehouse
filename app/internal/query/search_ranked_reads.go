package query

import (
	"context"
	"slices"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/logsafe"
)

// The ranked (lexical) leg is the largest group of slow searches, and whether
// it was waiting on the disk is knowable only per request. Postgres counts it
// in pg_stat_statements, parallel workers included, and the leg's row there
// moves only when its statement ends. So the counters can be read for the
// first time after the search is already slow: a normal search asks nothing,
// and a slow one is measured without holding its answer.
//
// Reading them by statement text makes the server load the text of every
// statement it tracks, about twenty times the cost of reading them by id. The
// first reading finds the id and the rest use it.
//
// A row belongs to one role, database, id and level. Both lookups name all but
// the id, so another role's searches never count, and LIMIT 2 lets a text that
// has two ids show itself: which one ran is then unknowable.
const (
	rankedCountersColumns = "SELECT queryid, stats_since, calls, shared_blks_read AS blocks, shared_blk_read_time AS wait_ms "
	rankedCountersScope   = " AND toplevel AND dbid = (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database()) " +
		"AND userid = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = current_user) LIMIT 2"
	rankedCountersByTextSQL = rankedCountersColumns + "FROM public.pg_stat_statements(true) WHERE query = $1" + rankedCountersScope
	rankedCountersByIDSQL   = rankedCountersColumns + "FROM public.pg_stat_statements(false) WHERE queryid = $1" + rankedCountersScope
)

// rankedCountersTimeout bounds one reading; a measurement is never worth a
// connection held for longer.
const rankedCountersTimeout = 2 * time.Second

// rankedReads is what a slow search's ranked leg read from outside
// Postgres's own cache. -1 is unmeasured: 0 would read as a leg that found
// every page in memory.
type rankedReads struct {
	Blocks int64
	// WaitMillis adds up every process of the leg, so it can exceed the leg's
	// own time. Whole milliseconds, rounded down: 0 beside blocks is a measured
	// wait under 1 ms, which fits pages the operating system had cached but
	// does not prove it. -1 beside blocks means no wait was counted at all,
	// as when track_io_timing is off.
	WaitMillis int64
}

var unmeasuredReads = rankedReads{Blocks: -1, WaitMillis: -1}

type rankedCounters struct {
	queryID       int64
	statsSince    string
	calls, blocks int64
	waitMillis    float64
	readAt        time.Time
}

// oneExecution says whether the counters moved from before to after by exactly
// one finished statement. Anything else (another id, a reset in between, a
// counter that went down, no completion or several) is not this search's.
func (after rankedCounters) oneExecution(before rankedCounters) bool {
	return after.sameStatement(before) && after.calls-before.calls == 1 &&
		after.blocks >= before.blocks && after.waitMillis >= before.waitMillis
}

func (after rankedCounters) sameStatement(before rankedCounters) bool {
	return after.queryID == before.queryID && after.statsSince == before.statsSince
}

// rankedReadsProbe measures one ranked leg. It does nothing until the search
// is slow.
type rankedReadsProbe struct {
	timer  *time.Timer
	before chan *rankedCounters
	// done is closed once reads is set; nil when nothing was measured.
	done  chan struct{}
	reads rankedReads
}

// startRankedReads arms the first reading for the moment the search becomes
// slow. Call it just before the ranked leg starts. A script's search is never
// measured: ScriptRunner wraps the leg in a statement of its own, so the row
// looked up here would hold only other searches' reads.
func (s *Service) startRankedReads(ctx context.Context, runner ArgsRunner, searchStarted time.Time) *rankedReadsProbe {
	probe := &rankedReadsProbe{before: make(chan *rankedCounters, 1), reads: unmeasuredReads}
	if _, script := runner.(ScriptRunner); script || s.slowSearchThreshold <= 0 || s.rankedCountersMissing.Load() {
		return probe
	}
	probe.timer = time.AfterFunc(s.slowSearchThreshold-time.Since(searchStarted), func() {
		probe.before <- s.readRankedCounters(ctx, runner)
	})
	return probe
}

// finishRankedReads is called when the ranked leg has returned. It never waits: the
// second reading runs behind the answer, and whenMeasured hands it on.
func (s *Service) finishRankedReads(ctx context.Context, runner ArgsRunner, probe *rankedReadsProbe, legErr error) {
	if probe.timer == nil || probe.timer.Stop() || legErr != nil {
		return
	}
	ended := time.Now()
	probe.done = make(chan struct{})
	go func() {
		defer close(probe.done)
		before := <-probe.before
		// A first reading that came back after the leg ended may already
		// count it, and then the difference is some other search's.
		if before == nil || before.readAt.After(ended) {
			return
		}
		after := s.readRankedCounters(ctx, runner)
		if after == nil {
			return
		}
		if !after.oneExecution(*before) {
			// A row that did not move is no longer the statement searches run:
			// it gets a new id when its function is recreated. One that moved
			// twice is, and the next slow search can use its id.
			if !after.sameStatement(*before) || after.calls <= before.calls {
				s.rankedStatementID.Store(0)
			}
			return
		}
		probe.reads.Blocks = after.blocks - before.blocks
		// Blocks with no wait at all means track_io_timing is off. A wait under
		// a millisecond is a measurement, and is stored as 0.
		if wait := after.waitMillis - before.waitMillis; wait > 0 || probe.reads.Blocks == 0 {
			probe.reads.WaitMillis = int64(wait)
		}
	}()
}

// whenMeasured calls use with the ranked leg's reads: at once when there is
// nothing to wait for, otherwise behind the caller.
func (p *rankedReadsProbe) whenMeasured(use func(rankedReads)) {
	if p == nil || p.done == nil {
		use(unmeasuredReads)
		return
	}
	go func() {
		<-p.done
		use(p.reads)
	}()
}

func (s *Service) readRankedCounters(ctx context.Context, runner ArgsRunner) *rankedCounters {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rankedCountersTimeout)
	defer cancel()
	statement, arg := rankedCountersByTextSQL, any(searchHybridLexicalSQL)
	if id := s.rankedStatementID.Load(); id != 0 {
		statement, arg = rankedCountersByIDSQL, id
	}
	raw, err := runner.QueryArgs(ctx, statement, []any{arg}, 2)
	if err != nil {
		// No extension, no function or no permission will not change while
		// this process runs; do not log a failure for every slow search.
		if slices.Contains([]string{"42P01", "42883", "42501", "55000"}, logsafe.SQLState(err)) {
			s.rankedCountersMissing.Store(true)
		}
		return nil
	}
	if len(raw.Rows) != 1 {
		s.rankedStatementID.Store(0)
		return nil
	}
	row := raw.Rows[0]
	id, idOK := row["queryid"].(int64)
	since, sinceOK := row["stats_since"].(string)
	calls, callsOK := row["calls"].(int64)
	blocks, blocksOK := row["blocks"].(int64)
	wait, waitOK := row["wait_ms"].(float64)
	if !idOK || id == 0 || !sinceOK || since == "" || !callsOK || !blocksOK || !waitOK {
		s.rankedStatementID.Store(0)
		return nil
	}
	s.rankedStatementID.Store(id)
	return &rankedCounters{queryID: id, statsSince: since, calls: calls, blocks: blocks, waitMillis: wait, readAt: time.Now()}
}
