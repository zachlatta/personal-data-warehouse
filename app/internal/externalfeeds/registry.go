// Package externalfeeds defines outgoing read interfaces, distinct from upstream MCP connections.
package externalfeeds

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/zachlatta/personal-data-warehouse/app/internal/voicememo"
)

type Definition struct {
	Scope       string                               `json:"scope"`
	Path        string                               `json:"path"`
	DisplayName string                               `json:"display_name"`
	Description string                               `json:"description"`
	SourceSQL   string                               `json:"-"`
	Handler     func(Definition, Store) http.Handler `json:"-"`
}

// Adding a feed means one entry here plus its source query. Authentication,
// cursor delivery, usage accounting and the management UI consume this registry.
var definitions = []Definition{{
	Scope: "feed:voice-memos", Path: "/api/external-feeds/voice-memos", DisplayName: "Voice memos",
	Description: fmt.Sprintf("Recordings from the last %d hours after transcription and current recording enrichment. A one-speaker memo from the owner's own recorder (Google Recorder, Apple Voice Memos) is listed as soon as it is transcribed, with its raw transcript, source title and empty enrichment fields, then again once enriched. Stopped-and-restarted recordings may arrive as separate parts; session joining does not hold them back.", voicememo.WorkflowWindowHours),
	SourceSQL:   voiceFeedSQL, Handler: NewHandler,
}}

func All() []Definition { return append([]Definition(nil), definitions...) }
func Lookup(scope string) (Definition, bool) {
	for _, d := range definitions {
		if d.Scope == scope {
			return d, true
		}
	}
	return Definition{}, false
}
func IsScope(scope string) bool { _, ok := Lookup(scope); return ok }

type Store interface {
	Page(context.Context, Definition, uint64, int) ([]map[string]any, uint64, bool, error)
}

type UnavailableStore struct{}

func (UnavailableStore) Page(context.Context, Definition, uint64, int) ([]map[string]any, uint64, bool, error) {
	return nil, 0, false, errors.New("feed store unavailable")
}

// One unified source query; never return storage URLs or audio credentials.
//
// A recording is listed once its enrichment is at least as new as the
// transcription it consumed. One case does not wait: a memo from the owner's
// own recorder (Google Recorder, Apple Voice Memos) in which the transcriber
// heard exactly one speaker, because enrichment then adds a title and a summary
// but hardly changes the words. It is listed with its raw transcript, its
// source title and NULL enrichment fields, never those of an older transcript,
// and is delivered again when its enrichment is stored. Conversations, calls,
// voicemails and every other source wait.
//
// Speaker labels are stored after the transcription run, so they count only
// when they belong to that run's transcript, and one missing or blank label
// makes the memo wait. The run must also be of the recording's current audio.
//
// OFFSET 0 keeps the planner from merging the one-speaker lookup into the join,
// where it would read the segments of every enriched recording on each refresh.
//
// Keep the SQL literal for the warehouse integration test.
// TestRecoveryWindowMatchesExternalFeed verifies the cutoff against the uploader.
const voiceFeedSQL = `SELECT jsonb_build_array(m.source,m.account,m.recording_id)::text AS item_key,
 m.recorded_at, to_jsonb(m)::text AS payload_json FROM (
 SELECT r.source, r.account, r.recording_id, r.content_sha256,
 r.recorded_at, r.duration_seconds,
 CASE WHEN state.enriched THEN r.title ELSE COALESCE(NULLIF(r.source_title, ''), r.filename) END AS title,
 CASE WHEN state.enriched THEN r.summary END AS summary,
 CASE WHEN state.enriched THEN r.transcript ELSE solo.transcript_text END AS transcript,
 CASE WHEN state.enriched THEN r.participants_json END AS participants_json,
 CASE WHEN state.enriched THEN r.action_items_json END AS action_items_json,
 CASE WHEN state.enriched THEN r.evidence_json END AS evidence_json,
 CASE WHEN state.enriched THEN r.calendar_event_id END AS calendar_event_id,
 CASE WHEN state.enriched THEN r.calendar_confidence END AS calendar_confidence,
 CASE WHEN state.enriched THEN r.meeting_start_at END AS meeting_start_at,
 CASE WHEN state.enriched THEN r.meeting_end_at END AS meeting_end_at,
 r.transcribed_at,
 CASE WHEN state.enriched THEN r.enriched_at END AS enriched_at
 FROM @marts_voice_memos_recordings r
 CROSS JOIN LATERAL (
  SELECT r.enrichment_provider IS NOT NULL AND COALESCE(r.enriched_at >= r.transcribed_at, false) AS enriched
 ) state
 LEFT JOIN LATERAL (
  SELECT run.transcript_text FROM @apple_voice_memos_transcription_runs run
  WHERE NOT state.enriched AND r.source IN ('google_recorder', 'apple_voice_memos')
  AND run.source = r.source AND run.account = r.account AND run.recording_id = r.recording_id
  AND run.provider = r.transcript_provider AND run.provider_transcript_id = r.provider_transcript_id
  AND run.content_sha256 = r.content_sha256 AND run.transcript_text ~ '[^[:space:]]'
  AND (SELECT min(btrim(s.speaker_label)) <> '' AND min(btrim(s.speaker_label)) = max(btrim(s.speaker_label))
   FROM @apple_voice_memos_transcript_segments s
   WHERE s.source = run.source AND s.account = run.account AND s.recording_id = run.recording_id
   AND s.provider = run.provider AND s.provider_transcript_id = run.provider_transcript_id)
  OFFSET 0
 ) solo ON true
 WHERE r.recorded_at >= now() - interval '48 hours' AND r.recorded_at <= now()
 AND r.transcribed_at IS NOT NULL AND r.is_deleted = 0
 AND CASE WHEN state.enriched THEN r.transcript IS NOT NULL AND btrim(r.transcript) <> ''
  ELSE solo.transcript_text IS NOT NULL END
 ) m`
