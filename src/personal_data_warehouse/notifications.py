"""Transactional timeline notification outbox. The Go app owns delivery and opens.

Capture inserts, not seq changes: enrichment and priority re-walks must never page
someone again. Installation is inert until the authenticated experiment switch is on.
"""

TABLES = ("notification_state", "notification_events", "notification_deliveries", "web_push_devices",
          "notification_mutes", "intelligence_watch_state")


def ensure_notification_tables(warehouse):
    if not warehouse._relation_exists("android_notification_events"):
        warehouse.ensure_android_notifications_tables()
    # CREATE OR REPLACE VIEW cannot drop a column: the view exposed event_ts
    # (beside occurred_at for one deploy) until 2026-10-25.
    if warehouse._relation_exists("marts_notifications") and "event_ts" in warehouse._present_columns(
        "marts_notifications"
    ):
        warehouse._command("DROP VIEW @marts_notifications")
    for statement in STATEMENTS:
        warehouse._command(statement)
    # An outbox made before scans paged accepted only direct and cc.
    outbox = warehouse.sql_relation("notification_events")
    if not warehouse._query(
        "SELECT 1 FROM pg_constraint WHERE conrelid = %s::regclass AND contype = 'c' "
        "AND pg_get_constraintdef(oid) LIKE %s", (outbox, "%'self'%")):
        warehouse._command("ALTER TABLE @notification_events DROP CONSTRAINT IF EXISTS notification_events_priority_check")
        warehouse._command("ALTER TABLE @notification_events ADD CONSTRAINT notification_events_priority_check "
                           "CHECK (priority IN ('self','direct','cc'))")
    for logical in (
        *TABLES,
        "capture_timeline_notification",
        "marts_notifications",
        "marts_notification_deliveries",
        "marts_notification_health",
        "marts_notification_coverage",
    ):
        warehouse._apply_catalog_grant(logical)
    # Do not take a table-wide DDL lock on the large timeline at every sync:
    # only when the trigger is missing or its WHEN clause is not the current one.
    # Only `direct` pages (since 2026-09-20): a week of direct + cc was 1,136
    # Slack cc pushes at a 2% open rate, 651 of them over an hour old when
    # sent, against 171 direct at 7%. cc is for reading, not for paging.
    # A captured Pixel notification never pages (since 2026-10-31): Zach saw
    # it on the phone already, and PDW's own alerts came back through the
    # listener as `direct` and paged again. 589 of a week's 1,717 pushes were
    # these copies, 240 of them PDW echoing itself.
    # A scan pages although it is `self` (since 2026-11-01): Zach is standing
    # at the scanner, and the alert is his receipt that the document landed.
    current = warehouse._query(
        "SELECT pg_get_triggerdef(oid) FROM pg_trigger WHERE tgrelid = %s::regclass "
        "AND tgname = 'timeline_notification_insert'", (warehouse.sql_relation("timeline_events"),))
    if not current or NOTIFICATION_TRIGGER_WHEN not in current[0][0]:
        warehouse._command("""
            DO $$ BEGIN
                PERFORM set_config('lock_timeout', '3s', true);
                PERFORM pg_advisory_xact_lock(hashtext(%s || ':notification-trigger'));
                DROP TRIGGER IF EXISTS timeline_notification_insert ON @timeline_events;
                CREATE TRIGGER timeline_notification_insert AFTER INSERT ON @timeline_events
                FOR EACH ROW WHEN ((NEW.priority = 'direct' AND NEW.adapter <> 'android_notification')
                                   OR NEW.adapter = 'scan_document')
                EXECUTE FUNCTION @capture_timeline_notification();
            END $$
        """, (warehouse.sql_relation("timeline_events"),))


# What pg_get_triggerdef prints for the WHEN clause above; the ensure path
# compares against it so an older trigger (`IN ('direct','cc')`, `direct`
# including captured phone notifications, or one that does not page scans)
# is replaced.
NOTIFICATION_TRIGGER_WHEN = "OR (new.adapter = 'scan_document'::text)))"


# Reads timeline.events by column name, so the event_ts -> occurred_at
# migration replaces it in its own transaction (postgres.py) as well as here.
CAPTURE_FUNCTION_SQL = """CREATE OR REPLACE FUNCTION @capture_timeline_notification() RETURNS trigger
    LANGUAGE plpgsql AS $$ BEGIN
        IF (SELECT enabled = 1 FROM @notification_state WHERE id = 'timeline' FOR SHARE) THEN
            -- A source's first backfill inserts its whole history; an event
            -- days old is not news, so only recent ones page (the epoch means
            -- "time unknown" and still does).
            IF NEW.occurred_at > 'epoch'::timestamptz AND NEW.occurred_at < now() - interval '3 days' THEN
                RETURN NEW;
            END IF;
            -- A recurring invite lands as one row per expanded instance; page
            -- for the first instance seen and let the rest ride along.
            IF COALESCE(NEW.metadata->>'recurring_event_id', '') <> '' AND EXISTS (
                SELECT 1 FROM @notification_events
                WHERE adapter = NEW.adapter AND source = NEW.source
                  AND payload->>'recurring_event_id' = NEW.metadata->>'recurring_event_id') THEN
                RETURN NEW;
            END IF;
            -- The phone uploads a text as `bugle:<id>` until Google Messages
            -- writes its telephony row, then again as `content://sms/N`: the
            -- same message time in the same chat on the same phone pages once.
            IF NEW.adapter = 'android_message' AND COALESCE(NEW.metadata->>'chat_key', '') <> '' AND EXISTS (
                SELECT 1 FROM @notification_events
                WHERE adapter = 'android_message' AND event_ts = NEW.occurred_at
                  AND payload->'source_pk'->>'account' = NEW.source_pk->>'account'
                  AND payload->'source_pk'->>'device' = NEW.source_pk->>'device'
                  AND payload->'metadata'->>'chat_key' = NEW.metadata->>'chat_key') THEN
                RETURN NEW;
            END IF;
            INSERT INTO @notification_events (adapter, event_id, source, priority, event_ts, landed_at, payload)
            VALUES (NEW.adapter, NEW.event_id, NEW.source, NEW.priority::text, NEW.occurred_at, NEW.first_seen_at,
                jsonb_build_object('adapter',NEW.adapter,'event_id',NEW.event_id,'source',NEW.source,
                    'source_table',NEW.source_table,'source_pk',NEW.source_pk,
                    'actor',left(NEW.actor,200),'title',left(NEW.title,300),
                    'snippet',left(NEW.snippet,800),'context',left(NEW.context,200),
                    'recurring_event_id',COALESCE(NEW.metadata->>'recurring_event_id',''),
                    -- The keys the phone groups alerts under: a Slack thread, an
                    -- iMessage chat, a Gmail thread, a Google Messages chat (with
                    -- its name and whether it is a group, which the Android chat
                    -- notification shows).
                    'metadata',jsonb_strip_nulls(jsonb_build_object('thread_ts',NEW.metadata->>'thread_ts',
                                                  'chat_id',NEW.metadata->>'chat_id',
                                                  'thread_id',NEW.metadata->>'thread_id',
                                                  'chat_key',NEW.metadata->>'chat_key',
                                                  'chat_name',NEW.metadata->>'chat_name',
                                                  'group',NEW.metadata->'group'))))
            ON CONFLICT (adapter, event_id) DO NOTHING;
        END IF;
        RETURN NEW;
    END $$"""


# A per-source mute with an end (docs/notifications.md, "Muting one source"):
# the Go worker drops a muted source's events until muted_until. The Go app
# deploys first and creates the same table at startup
# (app/internal/notifications/mutes.go, notificationMutesDDL); a test pins the two.
MUTES_TABLE_SQL = """CREATE TABLE IF NOT EXISTS @notification_mutes (
        source text PRIMARY KEY,
        muted_until timestamptz NOT NULL,
        reason text NOT NULL DEFAULT '',
        created_at timestamptz NOT NULL DEFAULT now(),
        updated_at timestamptz NOT NULL DEFAULT now()
    )"""


# Whether Intelligence answers, and which alert of its outage was sent
# (docs/agents/mutations-and-app/intelligence-watch.md). The Go app owns the rows and creates the same
# table (app/internal/intelwatch/store.go, watchStateDDL); a test pins the two.
WATCH_TABLE_SQL = """CREATE TABLE IF NOT EXISTS @intelligence_watch_state (
        name text PRIMARY KEY,
        failing_since timestamptz NOT NULL DEFAULT 'epoch',
        alerted_since timestamptz NOT NULL DEFAULT 'epoch',
        recovered_at timestamptz NOT NULL DEFAULT 'epoch',
        sending_until timestamptz NOT NULL DEFAULT 'epoch',
        last_checked_at timestamptz NOT NULL DEFAULT 'epoch',
        updated_at timestamptz NOT NULL DEFAULT now()
    )"""


# The Android channel each source's alert renders into: notificationSources in
# app/internal/server/timeline_notifications.go, pinned by
# test_the_health_view_maps_sources_to_the_channels_the_go_app_uses.
SOURCE_CHANNELS = {
    "slack": "slack",
    "gmail": "mail",
    "apple_messages": "messages",
    "android_messages": "messages",
    "whatsapp": "whatsapp",
    "calendar": "calendar",
}
_SOURCE_CHANNEL_WHENS = " ".join(f"WHEN '{source}' THEN '{channel}'" for source, channel in SOURCE_CHANNELS.items())
SOURCE_CHANNEL_SQL = f"CASE n.source {_SOURCE_CHANNEL_WHENS} ELSE 'default' END"
# The channel a delivery (d) of an event (n) was rendered into: its own payload
# first, then its source, then the style's default (alertChannelID in Go).
DELIVERY_CHANNEL_SQL = f"""COALESCE(
                       NULLIF(d.payload->'android_style'->>'channel_id', ''),
                       NULLIF(d.payload->'android_alert_style'->>'channel_id', ''),
                       CASE n.source {_SOURCE_CHANNEL_WHENS}
                           ELSE CASE WHEN d.payload ? 'android_style' THEN 'messages' ELSE 'default' END END
                   )"""

# Shared CTEs for marts_ops.notification_health and marts_ops.notification_coverage:
# identify per-source Android channels that are off on the phone (explicitly
# reported via channel_disabled, or inferred off from >=2 listener-live misses
# within 7 days while another PDW channel posted afterward) and collect the
# settled 24h Android deliveries.
_ANDROID_CHANNEL_STATE_CTES = """android_watermark AS MATERIALIZED (
            SELECT LEAST(
                now() - interval '15 minutes',
                COALESCE((SELECT max(synced_at) FROM @android_notification_events), 'epoch'::timestamptz) - interval '2 minutes',
                COALESCE((SELECT max(event_at) FROM @android_notification_events), 'epoch'::timestamptz) - interval '2 minutes'
            ) AS cutoff_at
        ),
        pdw_phone_latest AS MATERIALIZED (
            SELECT max(e.event_at) AS latest_any_at
            FROM @android_notification_events e
            WHERE e.event_at >= now() - interval '7 days 15 minutes'
              AND e.package_name = 'com.zachlatta.pdw'
              AND e.event_type IN ('posted', 'active')
        ),
        pdw_phone_by_channel AS MATERIALIZED (
            SELECT e.channel_id, max(e.event_at) AS latest_channel_at
            FROM @android_notification_events e
            WHERE e.event_at >= now() - interval '7 days 15 minutes'
              AND e.package_name = 'com.zachlatta.pdw'
              AND e.event_type IN ('posted', 'active')
            GROUP BY e.channel_id
        ),
        settled_per_channel AS (
            SELECT d.id, d.device_id, d.accepted_at,
                   """ + DELIVERY_CHANNEL_SQL + """ AS channel_id
            FROM @notification_deliveries d
            LEFT JOIN @notification_events n ON n.id = d.notification_id
            CROSS JOIN android_watermark w
            WHERE d.status = 'provider_accepted'
              AND d.endpoint->>'platform' = 'android'
              AND d.accepted_at >= now() - interval '7 days'
              AND d.accepted_at < w.cutoff_at
        ),
        ranked_per_channel AS (
            SELECT s.*,
                   row_number() OVER (PARTITION BY s.device_id, s.channel_id ORDER BY s.accepted_at DESC) AS rn
            FROM settled_per_channel s
            WHERE s.channel_id IN ('messages', 'mail', 'calendar', 'slack', 'whatsapp')
        ),
        scored_per_channel AS (
            SELECT r.*,
                   EXISTS (
                       SELECT 1 FROM @android_notification_events e
                       WHERE e.event_type = 'posted'
                         AND e.event_at >= r.accepted_at - interval '15 minutes'
                         AND e.event_at <= r.accepted_at
                   )
                   AND EXISTS (
                       SELECT 1 FROM @android_notification_events e
                       WHERE e.event_type = 'posted'
                         AND e.event_at > r.accepted_at
                         AND e.event_at <= r.accepted_at + interval '15 minutes'
                   ) AS listener_live
            FROM ranked_per_channel r
            WHERE r.rn <= 3
        ),
        disabled_channel_candidates AS (
            SELECT s.device_id, s.channel_id, 'inferred'::text AS off_source
            FROM scored_per_channel s
            CROSS JOIN pdw_phone_latest pl
            LEFT JOIN pdw_phone_by_channel pc ON pc.channel_id = s.channel_id
            GROUP BY s.device_id, s.channel_id, pl.latest_any_at, pc.latest_channel_at
            HAVING count(*) FILTER (WHERE s.listener_live) >= 2
               AND pl.latest_any_at > max(s.accepted_at) FILTER (WHERE s.listener_live)
               AND (
                   pc.latest_channel_at IS NULL
                   OR pc.latest_channel_at < min(s.accepted_at) FILTER (WHERE s.listener_live) - interval '10 seconds'
               )
            UNION ALL
            SELECT d.device_id,
                   """ + DELIVERY_CHANNEL_SQL + """ AS channel_id,
                   CASE WHEN d.error = 'channel_disabled' THEN 'reported' ELSE 'inferred' END AS off_source
            FROM @notification_deliveries d
            LEFT JOIN @notification_events n ON n.id = d.notification_id
            LEFT JOIN pdw_phone_by_channel pc ON pc.channel_id = """ + DELIVERY_CHANNEL_SQL + """
            WHERE d.status = 'suppressed'
              AND d.error IN ('channel_disabled', 'channel_inferred_off')
              AND d.endpoint->>'platform' = 'android'
              AND d.updated_at >= now() - interval '7 days'
            GROUP BY d.device_id, 2, 3, pc.latest_channel_at
            HAVING pc.latest_channel_at IS NULL OR pc.latest_channel_at < max(d.updated_at)
        ),
        disabled_channels AS MATERIALIZED (
            SELECT device_id, channel_id,
                   CASE WHEN bool_or(off_source = 'reported') THEN 'reported' ELSE 'inferred' END AS off_source
            FROM disabled_channel_candidates
            GROUP BY device_id, channel_id
        ),
        android_24h AS MATERIALIZED (
            SELECT d.id, d.device_id, d.accepted_at, d.payload,
                   """ + DELIVERY_CHANNEL_SQL + """ AS channel_id
            FROM @notification_deliveries d
            LEFT JOIN @notification_events n ON n.id = d.notification_id
            CROSS JOIN android_watermark w
            WHERE d.status = 'provider_accepted'
              AND d.endpoint->>'platform' = 'android'
              AND d.accepted_at >= now() - interval '24 hours'
              AND d.accepted_at < w.cutoff_at
        )"""

STATEMENTS = (
    """CREATE TABLE IF NOT EXISTS @notification_state (
        id text PRIMARY KEY, enabled bigint NOT NULL DEFAULT 0,
        updated_at timestamptz NOT NULL DEFAULT now(),
        last_run_at timestamptz NOT NULL DEFAULT 'epoch',
        status text NOT NULL DEFAULT 'paused', error text NOT NULL DEFAULT ''
    )""",
    "INSERT INTO @notification_state (id) VALUES ('timeline') ON CONFLICT DO NOTHING",
    """CREATE TABLE IF NOT EXISTS @notification_events (
        id text PRIMARY KEY DEFAULT gen_random_uuid()::text,
        adapter text NOT NULL, event_id text NOT NULL, source text NOT NULL,
        priority text NOT NULL CHECK (priority IN ('self','direct','cc')),
        event_ts timestamptz NOT NULL, landed_at timestamptz NOT NULL,
        created_at timestamptz NOT NULL DEFAULT now(),
        payload jsonb NOT NULL, status text NOT NULL DEFAULT 'pending',
        UNIQUE (adapter, event_id)
    )""",
    "CREATE INDEX IF NOT EXISTS notification_events_pending_idx ON @notification_events (created_at, id) WHERE status = 'pending'",
    "CREATE INDEX IF NOT EXISTS notification_events_created_idx ON @notification_events (created_at)",
    "CREATE INDEX IF NOT EXISTS notification_events_series_idx ON @notification_events (adapter, source, (payload->>'recurring_event_id'))",
    "CREATE INDEX IF NOT EXISTS notification_events_message_time_idx ON @notification_events (adapter, event_ts)",
    """CREATE TABLE IF NOT EXISTS @notification_deliveries (
        id text PRIMARY KEY DEFAULT gen_random_uuid()::text,
        notification_id text NOT NULL, device_id text NOT NULL,
        transport text NOT NULL CHECK (transport IN ('expo','web')),
        endpoint jsonb NOT NULL, payload jsonb NOT NULL DEFAULT '{}',
        status text NOT NULL DEFAULT 'pending', attempt_count bigint NOT NULL DEFAULT 0,
        created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
        next_attempt_at timestamptz NOT NULL DEFAULT now(),
        lease_id text NOT NULL DEFAULT '', lease_until timestamptz NOT NULL DEFAULT 'epoch',
        ticket_id text NOT NULL DEFAULT '', error text NOT NULL DEFAULT '',
        accepted_at timestamptz NOT NULL DEFAULT 'epoch',
        receipt_at timestamptz NOT NULL DEFAULT 'epoch',
        opened_at timestamptz NOT NULL DEFAULT 'epoch',
        UNIQUE (notification_id, device_id)
    )""",
    "CREATE INDEX IF NOT EXISTS notification_deliveries_due_idx ON @notification_deliveries (status, next_attempt_at)",
    "CREATE INDEX IF NOT EXISTS notification_deliveries_notification_idx ON @notification_deliveries (notification_id)",
    "CREATE INDEX IF NOT EXISTS notification_deliveries_updated_idx ON @notification_deliveries (updated_at)",
    "CREATE INDEX IF NOT EXISTS notification_deliveries_device_open_idx ON @notification_deliveries (device_id, opened_at DESC)",
    "CREATE INDEX IF NOT EXISTS notification_deliveries_device_sent_idx ON @notification_deliveries (device_id, accepted_at DESC)",
    """CREATE TABLE IF NOT EXISTS @web_push_devices (
        id text PRIMARY KEY, subscription jsonb NOT NULL,
        device_name text NOT NULL DEFAULT '', status text NOT NULL DEFAULT 'active',
        registered_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
        error text NOT NULL DEFAULT ''
    )""",
    "CREATE INDEX IF NOT EXISTS web_push_devices_updated_idx ON @web_push_devices (updated_at)",
    MUTES_TABLE_SQL,
    "CREATE INDEX IF NOT EXISTS notification_mutes_updated_idx ON @notification_mutes (updated_at)",
    WATCH_TABLE_SQL,
    CAPTURE_FUNCTION_SQL,
    """CREATE OR REPLACE VIEW @marts_notifications AS
        SELECT id, adapter, event_id, source, priority,
               -- The timeline's time column name; the outbox's own column
               -- is still event_ts.
               NULLIF(event_ts,'epoch'::timestamptz) AS occurred_at,
               NULLIF(landed_at,'epoch'::timestamptz) AS landed_at,
               NULLIF(created_at,'epoch'::timestamptz) AS created_at,
               payload->>'actor' AS actor, payload->>'title' AS title,
               payload->>'snippet' AS snippet, status
        FROM @notification_events""",
    """CREATE OR REPLACE VIEW @marts_notification_deliveries AS
        SELECT id, notification_id, device_id, transport, status, attempt_count,
               NULLIF(created_at,'epoch'::timestamptz) AS created_at,
               NULLIF(updated_at,'epoch'::timestamptz) AS updated_at, error,
               NULLIF(accepted_at,'epoch'::timestamptz) AS accepted_at,
               NULLIF(receipt_at,'epoch'::timestamptz) AS receipt_at,
               NULLIF(opened_at,'epoch'::timestamptz) AS opened_at
        FROM @notification_deliveries""",
    # Keep marts_ops.notification_health's exact 7 columns (enabled, last_run_at,
    # error, status, android_accepted_24h, android_posted_24h, android_missing_24h)
    # so rolling back to an older CREATE OR REPLACE VIEW never fails with
    # "cannot drop columns from view". Off-channel counts and per-source coverage
    # live in marts_ops.notification_coverage below.
    """CREATE OR REPLACE VIEW @marts_notification_health AS
        WITH """ + _ANDROID_CHANNEL_STATE_CTES + """,
        recent_phone_events AS MATERIALIZED (
            SELECT e.event_at, e.channel_id, e.notification_tag, e.title, e.text, e.messages,
                   COALESCE(e.raw_json->'extras'->>'pdw.delivery_id', '') AS delivery_id,
                   string_to_array(COALESCE(e.raw_json->'extras'->>'pdw.event_ids', ''), E'\n') AS event_ids
            FROM @android_notification_events e
            WHERE e.event_at >= now() - interval '24 hours 10 seconds'
              AND e.package_name = 'com.zachlatta.pdw'
              AND e.event_type IN ('posted', 'active')
        ),
        android_window AS MATERIALIZED (
            SELECT d.id,
                   CASE
                       WHEN d.payload ? 'android_style' THEN EXISTS (
                           SELECT 1 FROM recent_phone_events e
                           WHERE (e.channel_id IN ('messages', 'slack', 'whatsapp') OR e.notification_tag = 'pdw-chat-plain')
                             AND e.event_at >= d.accepted_at - interval '10 seconds'
                             AND e.event_at < d.accepted_at + interval '12 hours'
                             AND (
                                 (e.delivery_id <> '' AND e.delivery_id = d.id)
                                 OR (COALESCE(d.payload->'android_style'->>'event_id', '') <> ''
                                     AND (d.payload->'android_style'->>'event_id') = ANY(e.event_ids))
                                 OR e.text = COALESCE(d.payload->>'body', '')
                                 OR EXISTS (
                                     SELECT 1 FROM jsonb_array_elements(
                                         CASE WHEN jsonb_typeof(e.messages) = 'array' THEN e.messages ELSE '[]'::jsonb END
                                     ) AS m
                                     WHERE m->>'text' = COALESCE(d.payload->>'body', '')
                                 )
                             )
                       )
                       ELSE EXISTS (
                           SELECT 1 FROM recent_phone_events e
                           WHERE e.channel_id IN ('default', 'mail', 'calendar', 'mutations')
                             AND e.event_at >= d.accepted_at - interval '10 seconds'
                             AND e.event_at < d.accepted_at + interval '12 hours'
                             AND (
                                 (e.delivery_id <> '' AND e.delivery_id = d.id)
                                 OR (e.title = COALESCE(d.payload->>'title', '')
                                     AND e.text = COALESCE(d.payload->>'body', ''))
                             )
                       )
                   END AS matched
            FROM android_24h d
            WHERE NOT EXISTS (
                SELECT 1 FROM disabled_channels dc
                WHERE dc.device_id = d.device_id AND dc.channel_id = d.channel_id
            )
        ),
        android_counts AS MATERIALIZED (
            SELECT count(*)::bigint AS android_accepted_24h,
                   count(*) FILTER (WHERE matched)::bigint AS android_posted_24h,
                   count(*) FILTER (WHERE NOT matched)::bigint AS android_missing_24h
            FROM android_window
        )
        SELECT s.enabled, NULLIF(s.last_run_at,'epoch'::timestamptz) AS last_run_at,
               CASE
                   WHEN s.error <> '' THEN s.error
                   WHEN c.android_missing_24h > 0 THEN
                       c.android_missing_24h::text || ' of ' || c.android_accepted_24h::text
                       || ' Android alerts accepted in 24h never appeared on the phone'
                   ELSE s.error
               END AS error,
               CASE WHEN s.enabled = 0 THEN 'paused'
                   WHEN s.status = 'error' THEN 'failing'
                   WHEN s.last_run_at < now() - interval '2 minutes' THEN 'stale'
                   WHEN EXISTS (SELECT 1 FROM @notification_deliveries
                                WHERE status IN ('failed','unknown') AND updated_at > now() - interval '1 day')
                        OR EXISTS (SELECT 1 FROM @notification_events WHERE status = 'pending'
                                   AND created_at < now() - interval '2 minutes')
                        OR EXISTS (SELECT 1 FROM @notification_events WHERE status = 'no_devices'
                                   AND created_at > now() - interval '1 day')
                        OR EXISTS (SELECT 1 FROM @notification_deliveries
                                   WHERE (status = 'pending' AND next_attempt_at < now() - interval '2 minutes')
                                      OR (status IN ('retry','sending') AND created_at < now() - interval '2 minutes')
                                      OR (status IN ('pending','retry','sending') AND created_at < now() - interval '6 minutes'))
                        OR c.android_missing_24h > 0 THEN 'attention'
                   ELSE 'ok' END AS status,
               c.android_accepted_24h,
               c.android_posted_24h,
               c.android_missing_24h
        FROM @notification_state s
        CROSS JOIN android_counts c
        WHERE s.id = 'timeline'""",
    """CREATE OR REPLACE VIEW @marts_notification_coverage AS
        WITH """ + _ANDROID_CHANNEL_STATE_CTES + """,
        disabled_counts AS MATERIALIZED (
            SELECT (
                (SELECT count(*) FROM @notification_deliveries d
                 WHERE d.status = 'suppressed'
                   AND d.error IN ('channel_disabled', 'channel_inferred_off')
                   AND d.endpoint->>'platform' = 'android'
                   AND d.updated_at >= now() - interval '24 hours')
                +
                (SELECT count(*) FROM android_24h d
                 WHERE EXISTS (
                     SELECT 1 FROM disabled_channels dc
                     WHERE dc.device_id = d.device_id AND dc.channel_id = d.channel_id
                 ))
            )::bigint AS android_channel_disabled_24h
        ),
        orig_app_7d AS MATERIALIZED (
            SELECT source, count(*)::bigint AS orig_cnt FROM (
                SELECT CASE
                    WHEN e.package_name = 'com.google.android.apps.messaging'
                     AND e.channel_id NOT IN ('bugle_broadcast_receiver_channel', 'bugle_connected_to_web_channel_v1', 'messages_for_web_notification_channel') THEN 'android_messages'
                    WHEN e.package_name = 'com.bluebubbles.messaging' THEN 'apple_messages'
                    WHEN e.package_name IN ('com.superhuman.mail', 'com.google.android.gm') AND e.channel_id NOT LIKE '%_sync' THEN 'gmail'
                    WHEN e.package_name = 'com.google.android.calendar' AND e.channel_id <> 'REMINDERS' THEN 'calendar'
                    WHEN e.package_name = 'com.Slack' THEN 'slack'
                    WHEN e.package_name = 'com.whatsapp' THEN 'whatsapp'
                END AS source
                FROM @android_notification_events e
                WHERE e.event_at >= now() - interval '7 days'
                  AND e.event_type = 'posted'
                  AND e.is_group_summary = 0
                  AND e.package_name IN (
                      'com.google.android.apps.messaging', 'com.bluebubbles.messaging',
                      'com.superhuman.mail', 'com.google.android.gm',
                      'com.google.android.calendar', 'com.Slack', 'com.whatsapp'
                  )
            ) sub
            WHERE source IS NOT NULL
            GROUP BY source
        ),
        source_stats AS MATERIALIZED (
            SELECT n.source,
                   """ + SOURCE_CHANNEL_SQL + """ AS channel_id,
                   EXISTS (
                       SELECT 1 FROM @notification_mutes m
                       WHERE m.source = n.source AND m.muted_until > now()
                   ) AS muted,
                   CASE
                       WHEN EXISTS (
                           SELECT 1 FROM disabled_channels dc
                           WHERE dc.off_source = 'reported'
                             AND dc.channel_id = """ + SOURCE_CHANNEL_SQL + """
                       ) THEN 'reported_off'
                       WHEN EXISTS (
                           SELECT 1 FROM disabled_channels dc
                           WHERE dc.off_source = 'inferred'
                             AND dc.channel_id = """ + SOURCE_CHANNEL_SQL + """
                       ) THEN 'inferred_off'
                       ELSE 'enabled'
                   END AS pdw_channel_state,
                   count(DISTINCT n.id)::bigint AS events_7d,
                   count(*) FILTER (WHERE d.status = 'suppressed' AND d.error = 'already_notified')::bigint AS already_notified_7d,
                   count(*) FILTER (WHERE d.status = 'suppressed' AND d.error IN ('channel_disabled', 'channel_inferred_off'))::bigint AS channel_disabled_7d,
                   count(*) FILTER (
                       WHERE d.status = 'provider_accepted'
                         AND NOT EXISTS (
                             SELECT 1 FROM disabled_channels dc
                             WHERE dc.device_id = d.device_id
                               AND dc.channel_id = """ + SOURCE_CHANNEL_SQL + """
                         )
                   )::bigint AS pdw_sent_7d
            FROM @notification_events n
            LEFT JOIN @notification_deliveries d ON d.notification_id = n.id
            WHERE n.created_at >= now() - interval '7 days'
              AND n.adapter <> 'mutation_policy'
            GROUP BY n.source
        ),
        source_labelled AS MATERIALIZED (
            SELECT st.source, st.channel_id,
                   (st.pdw_channel_state = 'enabled') AS pdw_channel_enabled,
                   st.pdw_channel_state,
                   st.muted,
                   st.events_7d, st.pdw_sent_7d, st.channel_disabled_7d, st.already_notified_7d,
                   COALESCE(oa.orig_cnt, 0)::bigint AS original_app_events_7d,
                   CASE
                       WHEN st.pdw_channel_state <> 'enabled' AND (COALESCE(oa.orig_cnt, 0) > 0 OR st.already_notified_7d > 0) THEN 'original_app'
                       WHEN st.pdw_channel_state <> 'enabled' THEN 'none'
                       WHEN st.muted THEN 'muted'
                       ELSE 'pdw'
                   END AS covered_by,
                   CASE
                       WHEN st.pdw_channel_state = 'reported_off' AND (COALESCE(oa.orig_cnt, 0) > 0 OR st.already_notified_7d > 0) THEN
                           CASE WHEN st.muted THEN 'muted; ' ELSE '' END
                           || 'covered by original app (PDW ' || st.channel_id || ' channel off)'
                       WHEN st.pdw_channel_state = 'inferred_off' AND (COALESCE(oa.orig_cnt, 0) > 0 OR st.already_notified_7d > 0) THEN
                           CASE WHEN st.muted THEN 'muted; ' ELSE '' END
                           || 'covered by original app (PDW ' || st.channel_id || ' channel inferred off)'
                       WHEN st.pdw_channel_state = 'reported_off' THEN
                           CASE WHEN st.muted THEN 'muted; ' ELSE '' END
                           || 'PDW ' || st.channel_id || ' channel off (no original-app alerts observed)'
                       WHEN st.pdw_channel_state = 'inferred_off' THEN
                           CASE WHEN st.muted THEN 'muted; ' ELSE '' END
                           || 'PDW ' || st.channel_id || ' channel inferred off (no original-app alerts observed)'
                       WHEN st.muted THEN 'muted (PDW ' || st.channel_id || ' channel on)'
                       ELSE 'alerting via PDW'
                   END AS note
            FROM source_stats st
            LEFT JOIN orig_app_7d oa ON oa.source = st.source
        ),
        coverage_rollup AS MATERIALIZED (
            SELECT COALESCE(string_agg(source || ': ' || note, '; ' ORDER BY source), '') AS coverage_summary,
                   COALESCE(jsonb_agg(
                       jsonb_build_object(
                           'source', source,
                           'channel_id', channel_id,
                           'pdw_channel_enabled', pdw_channel_enabled,
                           'pdw_channel_state', pdw_channel_state,
                           'muted', muted,
                           'covered_by', covered_by,
                           'events_7d', events_7d,
                           'pdw_sent_7d', pdw_sent_7d,
                           'channel_disabled_7d', channel_disabled_7d,
                           'already_notified_7d', already_notified_7d,
                           'original_app_events_7d', original_app_events_7d,
                           'note', note
                       ) ORDER BY source
                   ), '[]'::jsonb) AS source_coverage
            FROM source_labelled
        )
        SELECT dc.android_channel_disabled_24h,
               cov.coverage_summary,
               cov.source_coverage
        FROM disabled_counts dc
        CROSS JOIN coverage_rollup cov""",
)
