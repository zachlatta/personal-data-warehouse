"""The warehouse schema contract: base_* → derived_* → marts_* → timeline.

These tests describe the target layout itself rather than any one source's
tables, so they are the place a schema change has to be argued:

* the catalog is internally consistent and is the only editable authority
  (Python reads it, the Go file is generated from it);
* a fresh real-Postgres warehouse contains exactly the cataloged objects;
* the read-only query role can read every public relation, cannot reach
  ``private``, and reaches ``ops``/``internal`` only through the explicit
  application allowlist;
* discovery sorts base → derived → marts → timeline, hides the implementation
  schemas, and prominently recommends timeline as the starting point;
* no pre-reorg schema, relation, function, type, or rewriter survives.
"""

from __future__ import annotations

import ast
import json
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest
from dotenv import load_dotenv

from tests.local_test_runtime import provisions_template
from tests.warehouse_source import WAREHOUSE_SOURCE_FILES, warehouse_source
from tests.conftest import cleanup_test_warehouse, make_test_schema, open_test_warehouse

from personal_data_warehouse.postgres import POSTGRES_TABLES, PostgresWarehouse
from personal_data_warehouse.relations import (
    ALL_CANONICAL_SCHEMAS,
    BASE_SCHEMAS,
    CANONICAL_RELATIONS,
    CATALOG,
    DERIVED_SCHEMAS,
    DISCOVERABLE_SCHEMAS,
    HIDDEN_SCHEMAS,
    MARTS_SCHEMAS,
    expand_relations,
    physical_schema_name,
    relation,
)
from personal_data_warehouse.schema_upgrade import UPGRADE_PLAN
from personal_data_warehouse.timeline import TIMELINE_ADAPTERS, TIMELINE_TABLE_COVERAGE
from personal_data_warehouse_alice_voice_recordings.sync import SOURCE as ALICE_VOICE_RECORDINGS_SOURCE

REPO_ROOT = Path(__file__).resolve().parent.parent


def _postgres_url() -> str:
    load_dotenv()
    url = os.environ.get("POSTGRES_DATABASE_URL")
    if not url:
        pytest.skip("POSTGRES_DATABASE_URL is not set")
    return url


@pytest.fixture()
def warehouse():
    wh = open_test_warehouse(_postgres_url())
    try:
        yield wh
    finally:
        cleanup_test_warehouse(wh)


@provisions_template
def _provision_everything(wh: PostgresWarehouse) -> None:
    wh.ensure_tables()
    wh.ensure_calendar_tables()
    wh.ensure_contacts_tables()
    wh.ensure_google_drive_source_tables()
    wh.ensure_slack_tables()
    wh.ensure_apple_notes_tables()
    wh.ensure_apple_messages_tables()
    wh.ensure_apple_voice_memos_tables(backfill_content_hashes=False)
    wh.ensure_alice_voice_recordings_tables()
    wh.ensure_whatsapp_tables()
    wh.ensure_photos_tables()
    wh.ensure_resideo_tables()
    wh.ensure_comma_tables()
    wh.ensure_whoop_tables()
    wh.ensure_whoop_private_tables()
    wh.ensure_hacker_news_tables()
    wh.ensure_github_tables()
    wh.ensure_browser_history_tables()
    wh.ensure_x_tables()
    wh.ensure_android_notifications_tables()
    wh.ensure_android_messages_tables()
    wh.ensure_android_location_tables()
    wh.ensure_android_screen_time_tables()
    wh.ensure_openwhoop_tables()
    wh.ensure_screen_timelapse_tables()
    wh.ensure_agent_sessions_tables()
    wh.ensure_plaid_tables()
    wh.ensure_simplefin_tables()
    wh.ensure_finance_tables()
    wh.ensure_manual_finance_tables()
    wh.ensure_receipt_tables()
    wh.ensure_agent_tables()
    wh.ensure_whatsapp_client_session_table()
    wh.ensure_timeline_tables()
    wh.ensure_search_index_tables()
    wh.ensure_upstream_mutation_tables()
    wh.ensure_pipeline_health_tables()


# ---------------------------------------------------------------------------
# catalog contract
# ---------------------------------------------------------------------------


def test_catalog_layers_and_schema_names_are_consistent() -> None:
    for schema in BASE_SCHEMAS:
        assert schema.startswith("base_")
    for schema in DERIVED_SCHEMAS:
        assert schema.startswith("derived_")
    for schema in MARTS_SCHEMAS:
        assert schema.startswith("marts_")
    assert "timeline" in DISCOVERABLE_SCHEMAS
    assert set(HIDDEN_SCHEMAS) == {"ops", "private", "internal"}
    assert set(DISCOVERABLE_SCHEMAS).isdisjoint(HIDDEN_SCHEMAS)
    assert set(ALL_CANONICAL_SCHEMAS) == set(DISCOVERABLE_SCHEMAS) | set(HIDDEN_SCHEMAS)


def test_public_schemas_sort_base_then_derived_then_marts_then_timeline() -> None:
    """Plain alphabetical order is the intended listing order.

    A bare ``\\dn`` in psql, an ORDER BY table_schema, and the schema overview
    all agree without anyone hand-sorting them. It is not the reading order:
    consumers read timeline → marts_*/derived_* → base_* (AGENTS.md C5).
    """
    ordered = list(DISCOVERABLE_SCHEMAS)
    assert ordered == sorted(ordered)
    layers = [CATALOG.schema(name).layer for name in ordered]
    assert layers == sorted(layers, key=["base", "derived", "marts", "timeline"].index)


def test_catalog_ids_and_physical_locations_are_unique() -> None:
    ids = [obj.id for obj in CATALOG.objects]
    assert len(ids) == len(set(ids))
    physical = [(obj.schema, obj.name, obj.kind) for obj in CATALOG.objects]
    assert len(physical) == len(set(physical))


def test_catalog_object_counts_match_the_target_map() -> None:
    by_layer: dict[str, int] = {}
    for obj in CATALOG.objects:
        by_layer[obj.layer] = by_layer.get(obj.layer, 0) + 1
    assert by_layer == {
        # +2 base: base_comma.route_points/route_segments, each drive's GPS track.
        # +2 base: the comma source (base_comma.devices/routes), with +1 ops
        # (comma_sync_state).
        # +2 base: the resideo source (base_resideo.thermostats/thermostat_readings),
        # with +1 ops (resideo_sync_state) and +1 private (resideo_oauth_tokens).
        # +9 base: the whoop_private source (base_whoop_private), which adds
        # the time series the public WHOOP API has no endpoint for. It was 10
        # until 2026-08-26, when continuous heart rate moved to the same
        # six-second grain the workout-scoped table held and that table became a
        # second copy of identical readings; the workout view of the one series
        # is marts_health.workout_heart_rate_samples.
        # +3 base: the hacker_news source (base_hacker_news.items/user_items/
        # profile), with +1 ops (hacker_news_sync_state) and +1 private
        # (hacker_news_sessions, the published news.ycombinator.com cookie).
        # +3 base: the simplefin source (base_simplefin.accounts/transactions/
        # holdings), the second provider feed for the accounts Plaid links,
        # with +1 ops (simplefin_sync_state) and +1 marts
        # (marts_ops.simplefin_account_health, where its reconciliation onto
        # the Plaid-founded ledger accounts is a row per account).
        # +2 base: the muse source (base_muse.events, the agent's transcripts,
        # and base_muse.files, its persistent workspace).
        # +4 base: base_whoop_private.healthspan_weeks/.healthspan_contributors/
        # .lab_results/.coach_messages -- WHOOP Age, its contributors, Advanced
        # Labs and the WHOOP Coach, typed because the questions they answer
        # ("what is driving my WHOOP Age up") need numbers, not a 90 KB UI tree.
        # +2 base: base_gmail.labels and base_gmail.filters, the snapshot a
        # reviewed gmail.*_label / gmail.*_filter mutation is checked against,
        # with +1 ops (gmail_settings_sync_state).
        # +1 base: base_muse_code.events, the Muse coding CLI's transcripts
        # (a separate tool and source from Muse, Meta's hosted agent).
        # +4 base: the github source (base_github.commits/issues/comments/
        # events), with +1 ops (github_sync_state, per-stream search cursors).
        # +1 base: base_browser_history.visits, every Chrome/Brave/Safari
        # visit from the Mac uploader.
        # +1 base: base_argon.events, Google Antigravity CLI (agy) transcripts.
        # +2 base: base_feed.items/.events, the Feed tab's cards and the
        # clients' engagement log (docs/feed.md), +1 base_feed.item_versions,
        # every past version of a card.
        # +2 base: base_screen_timelapse.screenshots/.accessibility_trees, the
        # periodic whole-screen captures and their accessibility trees.
        # +1 base: base_google_recorder.recordings, the Pixel's voice memos.
        # +1 base: base_android_notifications.events, the Pixel's notifications.
        # +1 base: base_android_messages.messages, the Pixel's texts.
        # +1 base: base_android_messages.attachments, the files they carry.
        # +2 base: base_android_screen_time.events and .daily_usage, every
        # Android device's screen time.
        # +1 base: base_scans.documents, documents scanned from the scanner's panel.
        # +1 base: base_android_photos.files, the Pixel's gallery.
        # +2 base: base_x.posts/.user_posts, Zach's X posts, likes, bookmarks
        # and mentions from the Mac uploader.
        # +3 base: base_x.followers/.follower_events/.notifications, Zach's X
        # followers, follow/unfollow transitions, and account interactions.
        # +1 base: base_x.post_engagements, per-person reposts/quotes/replies/likes.
        # +1 base: base_x.post_metric_snapshots, the count history of Zach's posts.
        # +3 base: base_openwhoop.hr_samples/.daily_cycles/.activities, the
        # Pixel's OpenWhoop app's 1 Hz heart rate and its own estimates.
        # +1 base: base_whoop_private.stress_samples (per-minute WHOOP Stress
        # Monitor series materialized from stress documents).
        # +2 base: base_openwhoop.raw_ble_frames/.strap_events, the strap's
        # undecoded frames and its wrist, battery and link events.
        # +1 base: base_android_voicemails.voicemails, the phone dialer's
        # visual voicemails.
        # +4 base: base_intelligence.bots/.bot_turns/.bot_messages/.events.
        # +6 base: base_intelligence.comms_channels/.comms_topics/.comms_messages/
        # .comms_reactions/.comms_reads/.bot_comms_settings (Channels).
        # +1 base: base_intelligence.devboxes, burst dev box lifecycle (C11).
        # +2 base: base_whoop_private.heart_rate_seconds/.heart_rate_second_hours,
        # WHOOP's one-second heart rate and which hours of it were asked for.
        # +1 base: base_mac_screenshots.files, the screenshots taken on the Macs.
        # +1 base: base_intelligence.hosts, lifecycle and first use by provider.
        # +1 base: base_intelligence.run_agent_transcripts, copied session files.
        "base": 141,  # Duet events, channels, tasks, artifacts, sessions, routines, versions and files
        # +1 derived / +1 marts: derived_slack.file_fingerprints and its
        # marts_slack.image_fingerprints read view (Slack image identification).
        # +5 derived: derived_search.chunk_vectors and its four adapter
        # partitions, the semantic leg's per-chunk vectors with their filter
        # columns (a scoped ANN scan joined per-sha vectors to chunks before).
        # +2 derived: derived_voice_memos.continuity_judgments/.session_enrichments,
        # back-to-back recordings an agent judged one event.
        # +1 derived: derived_screen_timelapse.descriptions, an agent's reading
        # of each screen frame.
        # +1 derived: derived_finance.alert_reviews, an agent's decision on
        # each Capital One alert exact matching could not settle.
        # +1 derived: derived_ai_conversations.sessions, the stored per-session
        # roll-up the event tables' triggers recompute.
        "derived": 34,
        # +3 marts: the cross-source entry points marts_messages.messages and
        # marts_voice_memos.recordings/.transcript_segments, which gave the two
        # domains that had per-source views but no unified read interface one.
        # +2 marts / +2 ops: marts_ops.mart_view_health (level 2 of the health
        # contract -- the marts layer itself had no coverage at all) and
        # marts_ops.collation_health, over ops.mart_view_health and
        # ops.collation_health.
        # +2 marts: marts_ops.slack_conversation_health (per-conversation-type
        # discovery freshness -- pipeline_health rolls Slack up as one pipeline
        # and cannot see one type stall) and marts_slack.huddles (huddle
        # metadata parsed out of the huddle_thread message payload).
        # +4 marts: marts_health.cycles/.sleeps/.recoveries/.workouts, the first
        # read interface over BOTH WHOOP sources. Reading either raw schema alone
        # is wrong in a different direction, and their units disagree (private
        # HRV in SECONDS, public in milliseconds).
        # +1 marts: marts_health.workout_heart_rate_samples, which replaced the
        # retired base table of the same name by joining the one continuous
        # series to each workout's own bounds.
        # +1 marts: marts_files.attachments, the conformed input to every
        # attachment enrichment pass (C5), which retired the last raw-table
        # descriptors and let Apple Notes attachments be enriched at all.
        # +1 marts: marts_ops.timeline_priority_mix, contract C2 made visible per
        # source so a tier that swallows a source is a row, not a hunch.
        # +1 marts: marts_ops.agent_usage.
            # +2 marts: marts_ops.search_benchmark (latest health verdict) and
            # marts_ops.search_benchmark_history (append-only quality/latency trend).
        # +1 marts: marts_finance.commitments. Unfunded capital is a real future
        # cash obligation that had nowhere to live: an uncalled
        # commitment to a private fund could be in the corpus and no finance surface
        # would say so. It is deliberately not a
        # net-worth liability -- a commitment is contingent on the fund calling
        # it -- so it needed its own read interface.
            # +3 marts: marts_health.healthspan_weeks/.healthspan_contributors/
            # .lab_results, the read interface over those four tables.
            # +7 marts: marts_health.strength_sets/.strength_prs/.strain_targets/
            # .health_monitor/.stress_days/.trend_points/.workout_routes, views
            # over the WHOOP documents so nobody walks the raw JSON.
            # +1 marts: marts_ops.voice_memo_landing_health, S2's speed half: a
            # short memo took p50 9 min to become a transcript while S2 read
            # green, because coverage cannot see speed.
            # +1 marts: marts_voice_memos.sessions, those recordings merged.
            # +2 marts: marts_feed.item_engagement/.source_engagement, the
            # Feed tab's per-card and per-source engagement.
            # +1 marts: marts_feed.sessions, one row per sitting in the feed.
            # +1 marts: marts_screen_timelapse.active_screens, the frames where
            # a device was in use and what was on them.
            # +1 marts: rolling real-traffic search latency and saturation (C6).
            # +1 marts: marts_ops.agent_top_failures, failed agent calls by shape.
            # +1 marts: marts_ops.answer_benchmark, the answer verdict.
            # +1 marts: marts_android_screen_time.daily_usage, one row per real
            # Android bucket, because the base table repeats a bucket per upload.
            # +1 marts: marts_ops.source_upstream_health, each source's own
            # newest item against base_* (C11).
            # +1 marts: marts_ops.timeline_priority_correctness, the C2 verdict.
            # +1 marts: marts_ops.android_call_recordings_health, BCR upload
            # inventory against landed calls.
            # +1 marts: marts_ops.android_voicemails_health, the phone's
            # voicemail inventory against landed voicemails.
            # +1 marts: marts_voice_memos.start_screenshots, the phone screen
            # as a Pixel memo started.
            # +1 marts: marts_ops.mcp_connection_health, one row per proxied MCP
            # connection with its status and redacted last error.
            # +1 marts: marts_ops.screen_self_audit, the screen timelapse
            # checked against the self tier per channel (C2).
            # +1 marts: marts_ops.x_post_engagement_coverage, X's repost and
            # quote counts against the people recorded per post.
            # +2 marts: marts_health.heart_rate_samples (both heart-rate series,
            # unmerged) and marts_health.rr_intervals (OpenWhoop beat-to-beat).
            # +1 marts: marts_health.stress_samples (per-minute WHOOP Stress Monitor).
            # +2 marts: marts_health.weekly_plan/.weekly_plan_results, the WHOOP
            # Weekly Plan's daily progress and WHOOP's end-of-week verdict.
            # +2 marts: marts_contacts.people/.person_points, the lookup that
            # groups cards across the address books by email/phone, never name.
            # +2 marts: marts_ai_conversations.bot_turns/.bot_session_coverage.
            # +1 marts: marts_ops.agent_usage_daily, agent_usage by start day.
            # +2 marts: marts_ai_conversations.bot_channel_messages/.bot_channel_topics.
            # +1 marts: marts_ops.browser_change_health, one row per browser session.
            # +1 marts: marts_ops.notification_coverage, off-channel Android
            # skips and per-source alert coverage (companion to notification_health).
            # +1 marts: marts_health.strap_sensor_samples, the strap's motion, skin
            # temperature and SpO2 per second.
            # +4 marts: marts_health.strain_contributors, behavior_impacts,
            # behavior_impact_days and heart_rate_zones, WHOOP screens PDW stored or missed.
            # +1 marts: marts_health.heart_rate_seconds, one heart rate per second.
            # +1 marts: marts_ops.google_reconciliation, Google's own counts and
            # oldest dates against base_* (C29).
            "marts": 105,  # Duet sub-agents
        # +1 timeline: timeline.context(ref, before, after), the search-hit
        # neighborhood reader. +3 timeline: the semantic, literal, and fusion
        # helpers that let the app execute hybrid retrieval legs concurrently.
        # +1 internal: internal.search_text_preview, the match-windowed preview
        # helper both search functions use.
        "timeline": 12,
        # +1 ops / +1 private: whoop_private's sync state and its rotating
        # browser-session credential. Search convergence adds one ops row;
        # slack_sessions adds the pasted Slack web session that reviewed Slack
        # writes spend.
        # +1 ops: ops.uploader_heartbeats, the run verdict every remote-device
        # uploader posts, which is the first in-warehouse heartbeat those
        # pipelines have had.
        # +1 ops: ops.timeline_priority_mix, the collector's per-source tier-mix
        # snapshot behind marts_ops.timeline_priority_mix.
        # +1 ops: ops.agent_usage, the daily measurement of contract C3.
            # +2 ops: ops.search_benchmark_runs (current C8 health snapshot) and
            # ops.search_benchmark_history (every weekly measurement retained).
        # +1 ops: ops.alice_voice_recordings_sync_state. Alice is a daily
        # Dagster poll, not a device uploader, so ops.uploader_heartbeats never
        # covered it and it had no run state at all -- data freshness was its
        # only signal, on a source Zach records on ~34 days in 17 months. It
        # read 'stale' for weeks, with four marts views behind it, while the
        # poll ran and succeeded daily.
        # +2 ops: ops.search_request_timings (one row per real search, C6) and
        # ops.search_request_timing_state (its writer's heartbeat).
        # +1 ops: ops.answer_benchmark_runs, one row of counts per run.
        # +1 ops: ops.priority_benchmark_results, the daily C2 measurement.
        # +1 ops: ops.source_upstream_observations, what each source itself
        # says is its newest item (C11).
        # +4 ops: mutation auto-approval policies, their grants, every policy
        # decision, and the kill switch (app/internal/mutations/policy_store.go).
        # +1 ops: ops.notification_mutes, per-source alert mutes with an end.
        # +1 ops: ops.intelligence_watch_state, the app's outage-alert state.
        # +1 ops: ops.screen_self_audit, one row per channel per daily run.
        # +1 ops: ops.ai_conversation_session_rollup_state, the version of the
        # last full build of derived_ai_conversations.sessions.
        # +3 ops: temporary mutation approval tokens, every attempt one made,
        # and refused authentications (app/internal/mutations/approval_tokens.go).
        # +1 ops: ops.intelligence_sync_state.
        # +2 ops: ops.automatic_text_blocks (opt-out stop blocks and reviewer
        # clearances for automatic texts) and ops.uploader_heartbeat_history
        # (30-day check-in history for remote-device uploader heartbeats).
        # +1 ops: ops.agent_usage_daily, agent_usage by the day a session started.
        # +1 ops: ops.whoop_private_unserved_days, the days WHOOP had nothing for
        # when an outage catch-up asked again.
        # +1 ops: ops.upstream_mutation_browser_changes, account changes agents
        # made in a browser (app/internal/mutations/browser_changes.go).
        # +1 ops: ops.ai_processing_claims, durable per-(checksum, task, prompt_version)
        # claim leases so no identical file is paid for twice.
        # +1 ops: ops.google_reconciliation, one row per weekly run and Google
        # mailbox, calendar or Drive account.
        "ops": 72,  # Duet session event checkpoints and the last answer per item
        # +1 private: push_devices, the iOS app's registered push tokens.
        # +1 private: private.search_benchmark_labels, the benchmark's labels kept
        # where a lost gitignored directory cannot take them (C8's stated gap).
        # +1 private: private.app_access_tokens, issued bearer tokens beside the
        # master secret and the single-use cli_authorize codes.
        # +2 private: private.answer_benchmark_questions and _results, the
        # real questions, gold answers and the agent's graded answers.
        # +1 private: private.priority_benchmark_labels, the C2 label mirror.
        # +1 private: private.mutation_approval_token_secrets, the hashed claim
        # secrets and approval tokens.
        "private": 21,  # independent Duet login
        # +2 internal: the row-trigger functions that keep
        # derived_search.chunk_vectors in step with chunks and embeddings.
        # +2 internal: the Feed tab's card-versioning trigger and the guard
        # that keeps base_feed.item_versions append-only.
        # +1 internal: internal.search_hybrid_semantic_walk, one partition's
        # graph walk as a PARALLEL SAFE function so the walks share workers.
        # +2 internal: internal.search_text_pool and its PARALLEL SAFE
        # search_text_pool_partition, the lexical pool's partitions on workers.
        # +1 internal: the statement trigger function that recomputes
        # derived_ai_conversations.sessions for the sessions a write touched.
        "internal": 11,
    }


def test_catalog_records_the_target_physical_locations() -> None:
    expected = {
        # base: faithful source data
        "gmail_messages": ("base_gmail", "messages"),
        "gmail_attachments": ("base_gmail", "attachments"),
        "calendar_events": ("base_google_calendar", "events"),
        "contact_cards": ("base_google_contacts", "cards"),
        "google_drive_files": ("base_google_drive", "files"),
        "plaid_transactions": ("base_plaid", "transactions"),
        "slack_messages": ("base_slack", "messages"),
        "apple_contact_cards": ("base_apple_contacts", "cards"),
        "apple_notes": ("base_apple_notes", "notes"),
        "apple_messages": ("base_apple_messages", "messages"),
        "apple_voice_memos_files": ("base_apple_voice_memos", "files"),
        "apple_photos_files": ("base_apple_photos", "files"),
        "alice_voice_recordings": ("base_alice_voice_recordings", "recordings"),
        "whoop_sleeps": ("base_whoop", "sleeps"),
        "whatsapp_messages": ("base_whatsapp", "messages"),
        "chatgpt_events": ("base_chatgpt", "events"),
        "claude_code_events": ("base_claude_code", "events"),
        "manual_finance_documents": ("base_manual_finance", "documents"),
        # derived: modelled facts
        "apple_voice_memos_enrichments": ("derived_voice_memos", "enrichments"),
        "google_drive_file_texts": ("derived_documents", "google_drive_file_texts"),
        "slack_conversation_stats": ("derived_slack", "conversation_stats"),
        "slack_account_state_item_rows": ("derived_slack", "inbox_items"),
        "file_attachment_enrichments": ("derived_enrichment", "file_attachment_enrichments"),
        "media_fingerprints": ("derived_enrichment", "media_fingerprints"),
        "audio_transcripts": ("derived_enrichment", "audio_transcripts"),
        "photo_assets": ("derived_photos", "assets"),
        "photo_asset_files": ("derived_photos", "asset_files"),
        "finance_observations": ("derived_finance", "observations"),
        "finance_security_transactions": ("derived_finance", "security_transactions"),
        "finance_tax_lots": ("derived_finance", "tax_lots"),
        "manual_finance_extractions": ("derived_finance", "document_extractions"),
        "receipt_transaction_receipts": ("derived_receipts", "transaction_receipts"),
        # marts: domain read interfaces
        "clean_gmail_inbox": ("marts_inbox", "gmail_threads"),
        "clean_slack_inbox": ("marts_inbox", "slack_items"),
        "clean_contacts": ("marts_contacts", "contacts"),
        "clean_contact_points": ("marts_contacts", "contact_points"),
        "clean_apple_messages": ("marts_messages", "apple_messages"),
        "clean_whatsapp_messages": ("marts_messages", "whatsapp_messages"),
        "ai_conversation_events": ("marts_ai_conversations", "events"),
        "clean_agent_sessions": ("marts_ai_conversations", "sessions"),
        "photo_files": ("marts_photos", "files"),
        "clean_photos": ("marts_photos", "photos"),
        "photo_canonical_renditions": ("marts_photos", "canonical_renditions"),
        "clean_calendar_with_transcripts": ("marts_calendar", "events_with_voice_memos"),
        "clean_transcripts_no_calendar_match": ("marts_calendar", "unmatched_voice_memos"),
        "marts_finance_net_worth": ("marts_finance", "net_worth"),
        "marts_finance_net_worth_history": ("marts_finance", "net_worth_history"),
        "marts_finance_account_freshness": ("marts_finance", "account_freshness"),
        "marts_transaction_receipts": ("marts_receipts", "transaction_receipts"),
        # The warehouse's own operational read interface: freshness and health
        # per pipeline, with the ops snapshot behind it.
        "marts_pipeline_health": ("marts_ops", "pipeline_health"),
        "marts_pipeline_table_freshness": ("marts_ops", "table_freshness"),
        "marts_ops_plaid_item_health": ("marts_ops", "plaid_item_health"),
        # timeline: the entry point plus the search interface
        "timeline_events": ("timeline", "events"),
        "timeline_events_seq": ("timeline", "events_seq"),
        "timeline_priority": ("timeline", "timeline_priority"),
        "search_text_hit": ("timeline", "text_hit"),
        "search_text": ("timeline", "search_text"),
        "search_text_exact": ("timeline", "search_text_exact"),
        "search_text_sources": ("timeline", "search_text_sources"),
        # ops: source-prefixed so one flat schema cannot collide
        "gmail_sync_state": ("ops", "gmail_sync_state"),
        "pipeline_health": ("ops", "pipeline_health"),
        "pipeline_table_freshness": ("ops", "pipeline_table_freshness"),
        "calendar_sync_state": ("ops", "google_calendar_sync_state"),
        "contact_sync_state": ("ops", "google_contacts_sync_state"),
        "slack_sync_state": ("ops", "slack_sync_state"),
        "timeline_sync_state": ("ops", "timeline_sync_state"),
        "search_schema_state": ("ops", "search_schema_state"),
        "agent_runs": ("ops", "ai_processing_agent_runs"),
        "upstream_mutations": ("ops", "upstream_mutation_operations"),
        "upstream_mutation_requests": ("ops", "upstream_mutation_requests"),
        # private + internal
        "plaid_item_tokens": ("private", "plaid_item_tokens"),
        "chatgpt_sessions": ("private", "chatgpt_sessions"),
        "utf8_byte_prefix": ("internal", "utf8_byte_prefix"),
    }
    for logical, location in expected.items():
        rel = relation(logical)
        assert (rel.schema, rel.name) == location, logical


def test_alice_archive_source_uses_source_owned_name() -> None:
    assert ALICE_VOICE_RECORDINGS_SOURCE == "alice_voice_recordings"


def test_every_postgres_table_spec_is_a_cataloged_table() -> None:
    for name in POSTGRES_TABLES:
        obj = CATALOG.object(name)
        assert obj.kind == "table", name


def test_query_access_policy_matches_the_layer_contract() -> None:
    for obj in CATALOG.objects:
        if obj.layer in {"base", "derived", "marts", "timeline"}:
            assert obj.query_access == "public", obj.id
            assert obj.discoverable, obj.id
        elif obj.layer == "private":
            assert obj.query_access == "denied", obj.id
            assert obj.secret, obj.id
        else:
            assert obj.query_access in {"denied", "app_only", "execute_only"}, obj.id
            assert not obj.discoverable, obj.id

    # ops is reachable only for the operational surfaces the app itself renders.
    app_read = {obj.id for obj in CATALOG.objects if obj.query_access == "app_only"}
    assert app_read == {
        # The app renders backup posture on /pipelines, and it is the one health
        # question with no Dagster collector: only the loop inside the Postgres
        # container can ask pgbackrest anything.
        "pgbackrest_health",
        "timeline_sync_state",
        "search_chunk_sync_state",
        # Read through the marts_ops views by the /pipelines dashboard; granted
        # directly too so "when did gmail last update?" is answerable in SQL.
        "pipeline_health",
        "pipeline_table_freshness",
        # Levels 2 and 4 of the same dashboard: the marts layer's own health and
        # the collation-drift findings, both rendered by /pipelines.
        "mart_view_health",
        "collation_health",
        "search_health",
        "upstream_mutations",
        "upstream_mutation_requests",
        "upstream_mutation_events",
        "upstream_mutation_request_events",
        "upstream_mutation_browser_changes",
        "mutation_policies",
        "mutation_policy_grants",
        "mutation_policy_evaluations",
        "mutation_policy_settings",
        "mutation_approval_tokens",
        "mutation_approval_token_uses",
        "mutation_approval_token_inline_attempts",
        "agent_runs",
        "agent_run_events",
        "agent_run_tool_calls",
        "agent_claims",
    }
    assert {obj.id for obj in CATALOG.objects if obj.query_access == "execute_only"} == {
        "utf8_byte_prefix",
        "search_text_preview",
        "search_hybrid_semantic_walk",
        "search_text_pool",
        "search_text_pool_partition",
    }
    assert set(CATALOG.denied_schemas()) == {"private"}


def test_namespaced_schema_identifiers_stay_within_postgres_limit() -> None:
    namespace = make_test_schema("a_deliberately_long_integration_label")
    physicals = [physical_schema_name(schema, namespace=namespace) for schema in ALL_CANONICAL_SCHEMAS]
    for physical in physicals:
        assert len(physical.encode("utf-8")) <= 63, physical
        # The leak reaper keys on the pdw_test_<timestamp>_ prefix.
        assert physical.startswith("pdw_test_")
    assert len(set(physicals)) == len(physicals)


# ---------------------------------------------------------------------------
# catalog is the only authority
# ---------------------------------------------------------------------------


def test_go_catalog_is_generated_from_the_json_catalog() -> None:
    result = subprocess.run(
        [sys.executable, "scripts/generate_go_warehouse_catalog.py", "--check"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr or result.stdout


def test_the_go_catalog_check_never_writes_inside_the_tree(monkeypatch) -> None:
    # The agent image's tag hashes every file under app/ while other tests
    # run this check; a transient catalog_gen.go.check beside the target was
    # read mid-delete (FileNotFoundError) and could change the tag.
    import importlib.util

    spec = importlib.util.spec_from_file_location("gen_catalog_check", REPO_ROOT / "scripts/generate_go_warehouse_catalog.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    formatted: list[Path] = []
    real_gofmt = module._gofmt

    def recording_gofmt(path):
        formatted.append(Path(path).resolve())
        real_gofmt(path)

    monkeypatch.setattr(module, "_gofmt", recording_gofmt)
    monkeypatch.setattr(sys, "argv", ["generate_go_warehouse_catalog.py", "--check"])
    assert module.main() == 0
    assert formatted and not any(path.is_relative_to(REPO_ROOT.resolve()) for path in formatted)


def test_go_catalog_has_no_second_editable_relation_table() -> None:
    relations_go = (REPO_ROOT / "app/internal/warehouse/relations.go").read_text()
    assert "var Relations = map[string]Relation{" not in relations_go
    assert "var QueryableSchemas = []string{" not in relations_go
    generated = (REPO_ROOT / "app/internal/warehouse/catalog_gen.go").read_text()
    assert "DO NOT EDIT" in generated
    for logical in ("gmail_messages", "timeline_events", "search_text"):
        assert f'ID: "{logical}"' in generated


def test_catalog_json_round_trips_through_the_generator() -> None:
    payload = json.loads((REPO_ROOT / "src/personal_data_warehouse/warehouse_catalog.json").read_text())
    assert payload["version"] == CATALOG.version
    assert len(payload["objects"]) == len(CATALOG.objects)
    assert payload["start_here"]["schema"] == "timeline"


# ---------------------------------------------------------------------------
# no legacy naming layer
# ---------------------------------------------------------------------------


def test_relation_rewriters_and_legacy_aliases_are_gone() -> None:
    relations_py = (REPO_ROOT / "src/personal_data_warehouse/relations.py").read_text()
    assert "def qualify_sql_relations" not in relations_py
    assert "LEGACY_QUERY_ALIASES" not in relations_py
    assert "def query_relation" not in relations_py

    relations_go = (REPO_ROOT / "app/internal/warehouse/relations.go").read_text()
    assert "func QualifySQL" not in relations_go

    assert "agent_session_events" not in CANONICAL_RELATIONS
    assert "agent_session_events" not in POSTGRES_TABLES


def test_unknown_relation_markers_fail_instead_of_passing_through() -> None:
    with pytest.raises(KeyError):
        expand_relations("SELECT * FROM @not_a_relation")
    # A bare legacy name is left exactly as written, so Postgres rejects it
    # rather than the code silently resolving it somewhere.
    assert expand_relations("SELECT * FROM gmail_messages") == "SELECT * FROM gmail_messages"


def test_relation_markers_are_not_expanded_inside_literals_or_comments() -> None:
    sql = (
        "SELECT '@gmail_messages' AS literal, \"@gmail_messages\" AS ident\n"
        "-- @gmail_messages in a comment\n"
        "FROM @gmail_messages WHERE addr LIKE '%@example.com'"
    )
    expanded = expand_relations(sql)
    assert "'@gmail_messages'" in expanded
    assert '"@gmail_messages"' in expanded
    assert "-- @gmail_messages in a comment" in expanded
    assert "'%@example.com'" in expanded
    assert 'FROM "base_gmail"."messages"' in expanded


def test_no_runtime_legacy_migration_paths_remain() -> None:
    source = warehouse_source()
    for banned in (
        "_migrate_legacy_table_if_present",
        "_migrate_legacy_named_table_if_present",
        "_migrate_legacy_agent_session_events_if_present",
        "_migrate_file_attachment_enrichments_rename",
        "_migrate_timeline_priority_to_enum",
        "_drop_legacy_search_routines_if_present",
        "_drop_legacy_view_if_present",
        "_ensure_ai_conversation_events_insert_trigger",
    ):
        assert banned not in source, banned


def test_warehouse_sql_never_names_a_relation_bare() -> None:
    """A logical id in SQL must be written as an explicit @marker.

    This is the enforcement test for the rewriter's removal: bare tokens used to
    be rewritten for you, so re-introducing one would look like it worked
    locally and then resolve through the search_path in production.
    """
    names = set(CANONICAL_RELATIONS)

    def code_only(text: str) -> str:
        """Blank out SQL string literals and comments, like expand_relations does."""
        out: list[str] = []
        i, n = 0, len(text)
        while i < n:
            ch = text[i]
            if ch == "'":
                start = i
                i += 1
                while i < n:
                    if text[i] == "'":
                        i += 1
                        if i < n and text[i] == "'":
                            i += 1
                            continue
                        break
                    i += 1
                out.append(" " * (i - start))
                continue
            if ch == "-" and i + 1 < n and text[i + 1] == "-":
                start = i
                while i < n and text[i] != "\n":
                    i += 1
                out.append(" " * (i - start))
                continue
            out.append(ch)
            i += 1
        return "".join(out)

    sql_keyword = re.compile(
        r"\b(SELECT|INSERT\s+INTO|UPDATE|DELETE\s+FROM|FROM|JOIN|CREATE|ALTER|DROP|TRUNCATE)\b"
    )
    offenders: list[str] = []
    for path in (
        *WAREHOUSE_SOURCE_FILES,
        REPO_ROOT / "src/personal_data_warehouse/timeline.py",
    ):
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                parts = [node.value]
            elif isinstance(node, ast.JoinedStr):
                parts = [
                    v.value
                    for v in node.values
                    if isinstance(v, ast.Constant) and isinstance(v.value, str)
                ]
            else:
                continue
            text = " ".join(parts)
            if not sql_keyword.search(text):
                continue
            text = code_only(text)
            for match in re.finditer(r"(?<![@.\w])([A-Za-z_][A-Za-z0-9_]*)(?![\w.])", text):
                token = match.group(1)
                if token in names and token != "search_text":
                    offenders.append(f"{path.name}:{node.lineno}: {token}")
    assert not offenders, "bare warehouse relation tokens in SQL: " + "; ".join(
        sorted(set(offenders))[:20]
    )


def _stale_physical_names() -> set[str]:
    old_names = {
        f"{obj.previous_schema}.{obj.previous_name}"
        for obj in CATALOG.objects
        if obj.previous_schema
    }
    current = {f"{obj.schema}.{obj.name}" for obj in CATALOG.objects}
    return old_names - current


def _python_string_literals(path: Path) -> list[tuple[int, str]]:
    out: list[tuple[int, str]] = []
    tree = ast.parse(path.read_text())
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            parts = [node.value]
        elif isinstance(node, ast.JoinedStr):
            parts = [
                v.value for v in node.values if isinstance(v, ast.Constant) and isinstance(v.value, str)
            ]
        else:
            continue
        out.extend((node.lineno, text) for text in parts)
    return out


# Interpreted ("...") and raw (`...`) Go string literals. Comments are excluded
# deliberately: a stale name in a comment misleads a reader, a stale name in a
# literal is shipped behaviour — the query service's error hints are literals
# and are read by an agent as instructions.
_GO_STRING = re.compile(r'"(?:[^"\\\n]|\\.)*"|`[^`]*`', re.MULTILINE)


def _go_string_literals(path: Path) -> list[tuple[int, str]]:
    text = path.read_text()
    return [
        (text.count("\n", 0, m.start()) + 1, m.group(0)) for m in _GO_STRING.finditer(text)
    ]


def _markdown_documents() -> list[Path]:
    """Every prose document, with ``CLAUDE.md``'s symlink to ``AGENTS.md`` collapsed."""
    seen: set[Path] = set()
    docs: list[Path] = []
    for path in sorted(REPO_ROOT.glob("*.md")) + sorted((REPO_ROOT / "docs").rglob("*.md")):
        real = path.resolve()
        if real in seen:
            continue
        seen.add(real)
        docs.append(path)
    return docs


def test_no_module_names_a_pre_reorg_physical_relation() -> None:
    """No string anywhere may still spell an old ``schema.name``.

    The @marker sweep only reaches SQL the warehouse expands. SQL that crosses a
    boundary first — the voice-memo write-back queries the app's HTTP tool API,
    a report script builds its own statement — carries the physical name as a
    plain string, so it is exactly where a rename rots silently. It did: the
    write-back shipped ``apple_voice_memos.enrichments`` and broke on the first
    run after the cutover.

    The sweep covers Python, the Go app, **and the Markdown**, because the docs
    are executable for an agent: an agent that reads ``README.md`` and types the
    name it found there gets an undefined-relation error, and the docs went 28
    days after the reorg still telling it to query ``clean_gmail_inbox``.
    """
    stale = _stale_physical_names()
    # schema_upgrade.py is the one module whose whole job is the old layout.
    skip = {
        REPO_ROOT / "src/personal_data_warehouse/schema_upgrade.py",
        # Generated from the catalog's own `previous` blocks: mapping the old
        # location onto the new one is the entire point of the file.
        REPO_ROOT / "app/internal/warehouse/catalog_gen.go",
    }
    sources: list[tuple[Path, list[tuple[int, str]]]] = []
    for path in sorted((REPO_ROOT / "src").rglob("*.py")) + sorted((REPO_ROOT / "scripts").rglob("*.py")):
        if path not in skip:
            sources.append((path, _python_string_literals(path)))
    for path in sorted((REPO_ROOT / "app").rglob("*.go")):
        # Go tests feed old names in on purpose: they assert the undefined-relation
        # error still points at the new location.
        if path in skip or path.name.endswith("_test.go"):
            continue
        sources.append((path, _go_string_literals(path)))
    for path in _markdown_documents():
        sources.append((path, list(enumerate(path.read_text().splitlines(), 1))))

    # One compiled alternation and one search per chunk: 115 names x every
    # string literal in the repo as separate re.search calls was 9.7s of the
    # suite, and every stale name contains a dot, so a chunk without one is
    # skipped before the regex runs at all.
    stale_pattern = re.compile(
        r"(?<![\w.@])(" + "|".join(re.escape(name) for name in sorted(stale, key=len, reverse=True)) + r")(?![\w])"
    )
    offenders: list[str] = []
    for path, chunks in sources:
        for lineno, text in chunks:
            if "." not in text:
                continue
            for match in stale_pattern.finditer(text):
                offenders.append(f"{path.relative_to(REPO_ROOT)}:{lineno}: {match.group(1)}")
    assert not offenders, "pre-reorg physical names still in source: " + "; ".join(
        sorted(set(offenders))[:20]
    )


# A qualified relation reference, by shape rather than by a known-schema list, so
# a schema that never existed (``marts_derived_finance``) is caught too — that
# exact invention sat in four places in the docs, one of them presented as
# runnable verification SQL, for a month after the reorg.
_QUALIFIED_RELATION = re.compile(
    r"(?<![\w.])((?:base|derived|marts)_[a-z0-9_]+|timeline|ops|private|internal)"
    r"\.([a-z_][a-z0-9_]*)(\*?)"
)


def test_docs_only_name_relations_that_exist() -> None:
    """Every ``schema.relation`` in the prose must be in the catalog.

    Agents read these documents and type what they find. The stale-name sweep
    above only catches names the catalog remembers moving; this catches the
    other half — a name that was never right, or a relation that was deleted
    outright — by requiring every qualified reference to resolve.
    """
    live = {f"{obj.schema}.{obj.name}" for obj in CATALOG.objects}
    offenders: list[str] = []
    for path in _markdown_documents():
        for lineno, line in enumerate(path.read_text().splitlines(), 1):
            for match in _QUALIFIED_RELATION.finditer(line):
                if match.group(3) == "*":  # a `marts_finance.investment_*` glob in prose
                    continue
                token = f"{match.group(1)}.{match.group(2)}"
                if token not in live:
                    offenders.append(f"{path.relative_to(REPO_ROOT)}:{lineno}: {token}")
    assert not offenders, "docs name relations that do not exist: " + "; ".join(
        sorted(set(offenders))[:20]
    )


_GUIDE_TEMPLATE_ACTION = re.compile(r"\{\{.*?\}\}", re.DOTALL)
_GUIDE_THREE_PART_COLUMN = re.compile(
    r"`(((?:base|derived|marts)_[a-z0-9_]+|timeline|ops)\.[a-z_][a-z0-9_]*)\.([a-z_][a-z0-9_]*)`"
)
_GUIDE_TWO_PART_TOKEN = re.compile(r"`([a-z_][a-z0-9_]*)\.([a-z_][a-z0-9_]*)`")
_GUIDE_REL_BULLET_START = re.compile(
    r"^\s*-\s+`((?:base|derived|marts)_[a-z0-9_]+|timeline|ops)\.[a-z_][a-z0-9_]*`"
)
_GUIDE_VALUES_PAREN = re.compile(r"\bvalues\s*\([^)]*\)", re.DOTALL)

# Prose, literal values, search scopes, priority tiers, SQL types, and tool/CLI
# names that appear in `schema.relation` bullets in `app/internal/guide/`.
# This set is asserted disjoint from every real warehouse column name so a
# column mismatch can never be silenced by allowlisting a column name.
_GUIDE_NON_COLUMN_PROSE_TOKENS = frozenset(
    {
        # Priority tiers
        "self",
        "direct",
        "cc",
        "noise",
        "background",
        # Search scopes, modes, and guide topic names
        "agent_session",
        "android_messages",
        "drive",
        "exact",
        "finance",
        "health",
        "muse",
        "muse_file",
        "slack",
        "transcripts",
        "voice_memos",
        "whoop_private",
        # Tool names, response fields, and CLI/HTTP helpers
        "curl",
        "describe_table",
        "download_url",
        "get_object",
        "urllib",
        "wget",
        # SQL types and prose terms
        "jsonb",
        "measure",
        # Device and status/kind literals in relation descriptions
        "action_clicked",
        "active",
        "alert",
        "app_cancel",
        "behavior_impact",
        "cancel",
        "canceled",
        "cardio_details",
        "click",
        "clicked",
        "data_checksums",
        "duplicate",
        "expansion",
        "failing",
        "heads_up",
        "health_monitor",
        "health_tab",
        "high",
        "interruption_filter",
        "joltik",
        "pichu",
        "removed",
        "screen",
        "shade_closed",
        "shade_opened",
        "sleep_deep_dive",
        "status_bar",
        "strain_deep_dive",
        "strength_prs",
        "strength_workout",
        "trend",
        "unclassified",
        "unmatched_sale",
        "weekly_plan",
    }
)


def _iter_guide_relation_blocks(label: str, text: str) -> list[tuple[int, str]]:
    clean = _GUIDE_TEMPLATE_ACTION.sub(" ", text)
    lines = clean.splitlines()
    blocks: list[tuple[int, str]] = []
    cur: tuple[int, list[str]] | None = None
    cur_kind: str | None = None
    is_sources = label.endswith("sources.md")
    for lineno, line in enumerate(lines, 1):
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            if cur is not None:
                blocks.append((cur[0], "\n".join(cur[1])))
                cur = None
                cur_kind = None
            continue
        if stripped.startswith("|"):
            if cur is not None:
                blocks.append((cur[0], "\n".join(cur[1])))
                cur = None
                cur_kind = None
            blocks.append((lineno, line))
            continue
        if line.lstrip().startswith("- "):
            if cur is not None:
                blocks.append((cur[0], "\n".join(cur[1])))
                cur = None
                cur_kind = None
            if _GUIDE_REL_BULLET_START.match(line) or is_sources:
                cur = (lineno, [line])
                cur_kind = "bullet"
            continue
        if cur_kind == "bullet" and (line.startswith("  ") or line.startswith("\t")):
            assert cur is not None
            cur[1].append(line)
            continue
        if cur is not None:
            if cur_kind == "para":
                cur[1].append(line)
                continue
            blocks.append((cur[0], "\n".join(cur[1])))
            cur = None
            cur_kind = None
        if is_sources:
            cur = (lineno, [line])
            cur_kind = "para"
    if cur is not None:
        blocks.append((cur[0], "\n".join(cur[1])))
    return blocks


def _guide_column_mismatches(
    columns_by_relation: dict[str, set[str]],
    files: list[tuple[str, str]] | None = None,
) -> list[str]:
    all_columns = set().union(*columns_by_relation.values()) if columns_by_relation else set()
    leaked = sorted(_GUIDE_NON_COLUMN_PROSE_TOKENS & all_columns)
    assert not leaked, (
        "guide prose allowlist must never contain a real warehouse column name: "
        + ", ".join(leaked)
    )

    if files is None:
        guide_dir = REPO_ROOT / "app/internal/guide"
        files = [
            (str(path.relative_to(REPO_ROOT)), path.read_text())
            for path in sorted(guide_dir.rglob("*.md"))
        ]

    offenders: list[str] = []
    for label, raw_text in files:
        clean = _GUIDE_TEMPLATE_ACTION.sub(" ", raw_text)
        for match in _GUIDE_THREE_PART_COLUMN.finditer(clean):
            rel, col = match.group(1), match.group(3)
            if rel in columns_by_relation and col not in columns_by_relation[rel]:
                lineno = clean.count("\n", 0, match.start()) + 1
                offenders.append(f"{label}:{lineno}: {rel}.{col}")

        for lineno, block in _iter_guide_relation_blocks(label, raw_text):
            rels: list[str] = []
            for match in _QUALIFIED_RELATION.finditer(block):
                if match.group(3) == "*":
                    continue
                candidate = f"{match.group(1)}.{match.group(2)}"
                if candidate in columns_by_relation and candidate not in rels:
                    rels.append(candidate)
            if not rels:
                continue

            schemas = {rel.split(".", 1)[0] for rel in rels}
            for tok in re.findall(r"`\.?([a-z_][a-z0-9_]*)`", block):
                for schema in schemas:
                    candidate = f"{schema}.{tok}"
                    if candidate in columns_by_relation and candidate not in rels:
                        rels.append(candidate)

            for match in _GUIDE_TWO_PART_TOKEN.finditer(block):
                left, right = match.group(1), match.group(2)
                if f"{left}.{right}" in columns_by_relation:
                    continue
                table_rels = [
                    f"{schema}.{left}"
                    for schema in schemas
                    if f"{schema}.{left}" in columns_by_relation
                ]
                if table_rels and not any(
                    right in columns_by_relation[rel] for rel in table_rels
                ):
                    offenders.append(f"{label}:{lineno}: {left}.{right}")

            valid_columns = set().union(*(columns_by_relation[rel] for rel in rels))
            scan = re.split(r"Timeline source\b", block)[0]
            scan = _GUIDE_VALUES_PAREN.sub(" ", scan)
            for col in sorted(valid_columns, key=len, reverse=True):
                scan = re.sub(rf"`{re.escape(col)}`\s*\([^)]*\)", f"`{col}`", scan)
                scan = re.sub(rf"\(`{re.escape(col)}`\s+(?:in\s+|is\s+)?[^)]*\)", f"(`{col}`)", scan)
                scan = re.sub(rf"`{re.escape(col)}`\s+`[a-z0-9_]+`", f"`{col}`", scan)

            for match in re.finditer(r"`([a-z_][a-z0-9_]*)`", scan):
                tok = match.group(1)
                if (
                    tok in schemas
                    or tok in ALL_CANONICAL_SCHEMAS
                    or any(f"{schema}.{tok}" in columns_by_relation for schema in schemas)
                    or tok in _GUIDE_NON_COLUMN_PROSE_TOKENS
                ):
                    continue
                if tok not in valid_columns:
                    offenders.append(f"{label}:{lineno}: {', '.join(rels)} -> {tok}")

    return offenders


def test_guide_column_guard_flags_bad_column_names() -> None:
    fake_columns = {
        "marts_voice_memos.recordings": {
            "recording_id",
            "title",
            "summary",
            "transcript",
            "participants_json",
            "action_items_json",
            "transcript_model",
        },
        "marts_voice_memos.sessions": {
            "session_id",
            "recording_ids",
            "title",
            "summary",
            "transcript",
            "participants_json",
            "action_items_json",
        },
        "base_android_messages.messages": {
            "participants",
        },
    }
    synthetic = [
        (
            "app/internal/guide/topics/sources.md",
            (
                "- `marts_voice_memos.recordings` — with `title`, `summary`, `transcript`,\n"
                "  `participants`, `action_items` and {{if .CLI}}`pdw columns`{{else}}`describe_table`{{end}}.\n"
                "- `marts_voice_memos.sessions` — merged `recordings.action_items` and\n"
                "  `marts_voice_memos.sessions.participants`.\n"
            ),
        )
    ]
    assert _guide_column_mismatches(fake_columns, files=synthetic) == [
        "app/internal/guide/topics/sources.md:4: marts_voice_memos.sessions.participants",
        "app/internal/guide/topics/sources.md:1: marts_voice_memos.recordings -> participants",
        "app/internal/guide/topics/sources.md:1: marts_voice_memos.recordings -> action_items",
        "app/internal/guide/topics/sources.md:3: recordings.action_items",
    ]



# ---------------------------------------------------------------------------
# timeline routing
# ---------------------------------------------------------------------------


def test_timeline_source_tables_are_catalog_ids() -> None:
    for adapter in TIMELINE_ADAPTERS:
        assert adapter.source_table in CANONICAL_RELATIONS, adapter.name
    for name in TIMELINE_TABLE_COVERAGE:
        assert name in CANONICAL_RELATIONS, name


def test_renamed_timeline_source_tables_are_recorded_for_stored_rows() -> None:
    assert CATALOG.renamed_timeline_source_tables == {
        "agent_session_events": "ai_conversation_events"
    }
    assert UPGRADE_PLAN.timeline_source_table_renames == {
        "agent_session_events": "ai_conversation_events"
    }


# ---------------------------------------------------------------------------
# real Postgres: fresh provisioning matches the catalog exactly
# ---------------------------------------------------------------------------


def _inventory(wh: PostgresWarehouse, sql: str) -> set[tuple[str, str]]:
    return {
        (schema, name)
        for schema, name in wh._query(sql, (wh.physical_schema_names(include_hidden=True),))
    }


def test_fresh_database_object_inventory_matches_the_catalog(warehouse: PostgresWarehouse) -> None:
    _provision_everything(warehouse)
    namespace = warehouse.schema_namespace

    def expected(kinds: set[str]) -> set[tuple[str, str]]:
        return {
            (physical_schema_name(obj.schema, namespace=namespace), obj.name)
            for obj in CATALOG.objects
            if obj.kind in kinds
        }

    assert _inventory(
        warehouse,
        """
        SELECT n.nspname, c.relname
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = ANY(%s) AND c.relkind IN ('r', 'v', 'm', 'p')
        """,
    ) == expected({"table", "view"})

    assert _inventory(
        warehouse,
        """
        SELECT n.nspname, c.relname
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = ANY(%s) AND c.relkind = 'S'
        """,
    ) == expected({"sequence"})

    assert _inventory(
        warehouse,
        """
        SELECT n.nspname, p.proname
        FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
        WHERE n.nspname = ANY(%s)
        """,
    ) == expected({"function"})

    assert _inventory(
        warehouse,
        """
        SELECT n.nspname, t.typname
        FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace
        WHERE n.nspname = ANY(%s)
          AND (t.typrelid = 0 OR (SELECT c.relkind FROM pg_class c WHERE c.oid = t.typrelid) = 'c')
          AND NOT EXISTS (SELECT 1 FROM pg_type el WHERE el.oid = t.typelem AND el.typarray = t.oid)
        """,
    ) == expected({"type"})


def test_fresh_database_has_no_pre_reorg_schemas_or_shadowing_routines(
    warehouse: PostgresWarehouse,
) -> None:
    _provision_everything(warehouse)
    namespace = warehouse.schema_namespace
    legacy_schemas = [
        physical_schema_name(schema, namespace=namespace)
        for schema in (
            "gmail",
            "google_calendar",
            "google_contacts",
            "google_drive",
            "slack",
            "whatsapp",
            "apple_notes",
            "apple_messages",
            "apple_voice_memos",
            "apple_photos",
            "apple_contacts",
            "alice_voice_recordings",
            "whoop",
            "plaid",
            "chatgpt",
            "claude_code",
            "claude_desktop",
            "codex",
            "openclaw",
            "pi",
            "manual_finance",
            "marts",
            "search",
            "enrichment",
            "photos",
            "finance",
            "receipts",
            "ai_processing",
            "upstream_mutations",
            "util",
        )
    ]
    present = warehouse._query(
        "SELECT nspname FROM pg_namespace WHERE nspname = ANY(%s)", (legacy_schemas,)
    )
    assert present == []

    # The base namespace must hold nothing at all: a stale search_text() left
    # there silently shadowed the real one for 16 days, because unqualified
    # callers resolve through Postgres' default '"$user", public' search_path.
    leftovers = warehouse._query(
        """
        SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = %s AND c.relkind IN ('r', 'v', 'm', 'S')
        UNION ALL
        SELECT p.proname FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
        WHERE n.nspname = %s
        UNION ALL
        SELECT t.typname FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace
        WHERE n.nspname = %s
        """,
        (namespace, namespace, namespace),
    )
    assert leftovers == []


def test_schema_comments_publish_the_start_here_guidance(warehouse: PostgresWarehouse) -> None:
    timeline_schema = warehouse.physical_schema_name("timeline")
    comment = warehouse._query(
        "SELECT obj_description(n.oid, 'pg_namespace') FROM pg_namespace n WHERE n.nspname = %s",
        (timeline_schema,),
    )[0][0]
    assert "Start with timeline" in comment
    base_comment = warehouse._query(
        "SELECT obj_description(n.oid, 'pg_namespace') FROM pg_namespace n WHERE n.nspname = %s",
        (warehouse.physical_schema_name("base_gmail"),),
    )[0][0]
    assert "source data" in base_comment


def test_query_role_reads_public_relations_and_is_denied_private(
    warehouse: PostgresWarehouse,
) -> None:
    _provision_everything(warehouse)
    namespace = warehouse.schema_namespace
    role = warehouse.query_role

    for obj in CATALOG.objects:
        if not obj.is_relation:
            continue
        qualified = f'"{physical_schema_name(obj.schema, namespace=namespace)}"."{obj.name}"'
        readable = warehouse._query(
            "SELECT has_table_privilege(%s, %s, 'SELECT')", (role, qualified)
        )[0][0]
        if obj.query_access in {"public", "app_only"}:
            assert readable, f"{obj.id} should be readable by {role}"
        else:
            assert not readable, f"{obj.id} must not be readable by {role}"
            public_readable = warehouse._query(
                "SELECT has_table_privilege('public', %s, 'SELECT')", (qualified,)
            )[0][0]
            assert not public_readable, f"{obj.id} must not be readable by PUBLIC"

    private_schema = warehouse.physical_schema_name("private")
    usable = warehouse._query(
        "SELECT has_schema_privilege(%s, %s, 'USAGE')", (role, private_schema)
    )[0][0]
    assert not usable


def test_query_role_can_execute_the_search_interface(warehouse: PostgresWarehouse) -> None:
    _provision_everything(warehouse)
    role = warehouse.query_role
    # The trailing text[] is the priority-tier filter. It is part of the
    # signature the query role must be able to execute, not an optional extra:
    # adding the parameter OVERLOADS rather than replaces, so the old four-arg
    # forms were dropped deliberately and naming one here would assert a
    # privilege on a function that no longer exists.
    for logical, signature in (
        ("search_text", "(text, integer, text[], timestamptz, text[])"),
        ("search_text_exact", "(text, integer, text[], timestamptz, text[])"),
        ("search_text_sources", "()"),
        ("utf8_byte_prefix", "(text, integer)"),
    ):
        rel = relation(logical).with_namespace(warehouse.schema_namespace)
        executable = warehouse._query(
            "SELECT has_function_privilege(%s, %s, 'EXECUTE')",
            (role, f'"{rel.schema}"."{rel.name}"{signature}'),
        )[0][0]
        assert executable, logical


def test_guide_only_names_columns_that_exist_on_their_relations(
    warehouse: PostgresWarehouse,
) -> None:
    """Every column named next to a relation in ``app/internal/guide/`` must exist.

    ``guide_test.go`` verifies that every ``schema.relation`` in the guide is in
    the catalog, but the Go catalog carries no column definitions. Checking the
    guide's column references against ``information_schema.columns`` on a freshly
    ensured warehouse catches stale or bare column names (such as
    ``participants`` / ``action_items`` in place of ``participants_json`` /
    ``action_items_json`` on ``marts_voice_memos.recordings``).
    """
    _provision_everything(warehouse)
    by_physical = {
        warehouse.physical_schema_name(schema): schema for schema in ALL_CANONICAL_SCHEMAS
    }
    rows = warehouse._query(
        """
        SELECT table_schema, table_name, column_name
        FROM information_schema.columns
        WHERE table_schema = ANY(%s)
        """,
        (list(by_physical),),
    )
    columns_by_relation: dict[str, set[str]] = {}
    for physical_schema, table_name, column_name in rows:
        rel = f"{by_physical[physical_schema]}.{table_name}"
        columns_by_relation.setdefault(rel, set()).add(column_name)

    offenders = _guide_column_mismatches(columns_by_relation)
    assert not offenders, "guide names columns that do not exist on their relations: " + "; ".join(
        offenders
    )


def test_every_ensure_path_adds_a_column_its_spec_gained_to_a_table_that_already_exists(
    warehouse: PostgresWarehouse,
) -> None:
    # CREATE TABLE IF NOT EXISTS leaves a long-lived table as it was, so a column
    # added to a TableSpec reached every fresh test database and failed every
    # insert in production: ops.pipeline_health (a46a143), ops.agent_usage
    # (5aae109), the health snapshots (f9de2aa), resideo_thermostats (f37f22b).
    # This provisions, drops a column from every table as an older deployment
    # would lack it, provisions again, and expects every column back.
    _provision_everything(warehouse)
    dropped: dict[str, str] = {}
    for table, spec in POSTGRES_TABLES.items():
        sql_name = warehouse.sql_relation(table)
        located = relation(table).with_namespace(warehouse.schema_namespace)
        schema, name = located.schema, located.name
        candidates = warehouse._query(
            """
            SELECT a.attname
            FROM pg_attribute a
            JOIN pg_class c ON c.oid = a.attrelid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = %s AND c.relname = %s AND c.relkind = 'r' AND a.attnum > 0 AND NOT a.attisdropped
              AND NOT EXISTS (SELECT 1 FROM pg_depend d
                              WHERE d.refobjid = c.oid AND d.refobjsubid = a.attnum AND d.deptype = 'n')
              AND NOT EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND a.attnum = ANY (i.indkey))
            ORDER BY a.attnum DESC
            """,
            (schema, name),
        )
        column = next((str(row[0]) for row in candidates if str(row[0]) in spec.columns and str(row[0]) not in spec.primary_key), None)
        if column is None:
            continue
        warehouse._command(f'ALTER TABLE {sql_name} DROP COLUMN "{column}"')
        dropped[table] = column
    assert "resideo_thermostats" in dropped and len(dropped) > 100

    _provision_everything(warehouse)

    missing = sorted(
        f"{table}.{column}" for table, column in dropped.items() if column not in warehouse._present_columns(table)
    )
    assert not missing, f"an existing table kept its old shape: {missing}"


def test_ensure_gives_up_adding_a_column_behind_a_held_lock(warehouse: PostgresWarehouse) -> None:
    # 2026-10-03: an ALTER on search_chunk_embeddings queued behind a REINDEX
    # CONCURRENTLY, every search read queued behind the ALTER, and the semantic
    # leg timed out for ~19 minutes. Adding a column must give up instead.
    import time

    import psycopg2

    from personal_data_warehouse.postgres import SPEC_COLUMN_ADD_LOCK_TIMEOUT

    warehouse.ensure_resideo_tables()
    table = warehouse.sql_relation("resideo_thermostats")
    warehouse._command(f'ALTER TABLE {table} DROP COLUMN "schedule_enabled"')
    holder = psycopg2.connect(_postgres_url())
    try:
        with holder.cursor() as cursor:
            cursor.execute(f"LOCK TABLE {table} IN ACCESS SHARE MODE")
            started = time.monotonic()
            warehouse.ensure_resideo_tables()
            waited = time.monotonic() - started
        assert waited < float(SPEC_COLUMN_ADD_LOCK_TIMEOUT.rstrip("s")) + 3, waited
        assert "schedule_enabled" not in warehouse._present_columns("resideo_thermostats")
    finally:
        holder.rollback()
        holder.close()

    warehouse.ensure_resideo_tables()
    assert "schedule_enabled" in warehouse._present_columns("resideo_thermostats")
