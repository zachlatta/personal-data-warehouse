"""Priority benchmark: private labels, checked proposed SQL, publication and measurement."""

import argparse
import json
import re
from pathlib import Path

from personal_data_warehouse import priority_benchmark as benchmark
from personal_data_warehouse.relations import expand_relations
from personal_data_warehouse.timeline import (
    TIMELINE_ADAPTERS,
    adapter_by_name,
    gmail_correspondents_sql,
)


def replace_required(sql, target, replacement, *, count=None):
    found = sql.count(target)
    if not found or (count is not None and found != count):
        raise ValueError(
            f'Adapter SQL shape changed: expected {count or "at least one"} occurrence(s) of {target!r}, found {found}'
        )
    return sql.replace(target, replacement)


def values(keys):
    return ",".join("(" + ",".join(map(benchmark.quote, key)) + ")" for key in keys)


#: The agent adapters' turns resolve their parent sessions inside the same
#: proposed run, so they are composed by hand below; every other adapter is
#: bound generically.
AGENT_ADAPTERS = ("agent_session", "agent_session_turn")
_ANCHOR_RE = re.compile(r"@([a-z_]+) t\b")
# A source read once inside a subquery aliased `t` (calendar_event keeps the
# newest sync_version per event with DISTINCT ON): bind the relation there,
# under its own name, so the subquery's selection still runs.
_SUBQUERY_ANCHOR_RE = re.compile(
    r"FROM \(\s*SELECT\b(?:(?!\bFROM\b).)*?\bFROM @([a-z_]+)\n(?:(?!\bFROM\b).)*?\)\s+t\b",
    re.DOTALL,
)
_EVENT_ID_RE = re.compile(
    r"COALESCE\(\(concat_ws\('\|', (t\.[a-z_]+(?:, t\.[a-z_]+)*)\)\), ''\)\s+AS event_id"
)
_PARAMS = dict(cursor_ts="'9999-01-01'::timestamptz", cursor_id="'~'", limit=100000)


def _bindable(adapter):
    """(target, relation, alias, key columns) when one source row is the event.

    An adapter qualifies when its source row appears once as `t` (directly,
    or through a subquery aliased `t` that reads the relation once) and its
    event_id is that row's key columns joined by `|`: binding that relation
    to the labeled rows then runs the adapter's own SELECT, with every probe
    into other rows intact, on exactly the labeled events.
    """
    sql = adapter.backfill_sql
    event_id = _EVENT_ID_RE.search(sql)
    if event_id is None:
        return None
    anchors = _ANCHOR_RE.findall(sql)
    if len(anchors) == 1:
        relation, target, alias = anchors[0], f"@{anchors[0]} t", "t"
    else:
        nested = _SUBQUERY_ANCHOR_RE.findall(sql)
        if anchors or len(nested) != 1:
            return None
        relation = nested[0]
        if len(re.findall(rf"@{relation}\b", sql)) != 1:
            return None
        target, alias = f"FROM @{relation}\n", relation
        if sql.count(target) != 1:
            return None
    try:
        sql % _PARAMS
    except (KeyError, ValueError):
        return None
    fields = tuple(field.removeprefix("t.") for field in event_id.group(1).split(", "))
    return target, relation, alias, fields


def supported_adapters():
    return set(AGENT_ADAPTERS) | {
        adapter.name for adapter in TIMELINE_ADAPTERS if _bindable(adapter) is not None
    }


_BENCHMARK_ACCOUNTS = (
    "benchmark_accounts AS MATERIALIZED (SELECT DISTINCT account FROM @gmail_messages)"
)


def _bound_adapter_sql(name, labels):
    target, relation, alias, fields = _bindable(adapter_by_name(name))
    selected = sorted(
        {tuple(r["event_id"].split("|")) for r in labels if r["adapter"] == name}
    )
    if any(len(key) != len(fields) for key in selected):
        raise ValueError(f"{name} event_ids must have {len(fields)} '|' parts")
    predicate = " AND ".join(f"original.{f}=wanted.{f}" for f in fields)
    bound = (
        f"(SELECT original.* FROM @{relation} original JOIN (VALUES {values(selected)}) "
        f"wanted({','.join(fields)}) ON {predicate}) {alias}"
    )
    if target.startswith("FROM "):
        bound = "FROM " + bound + "\n"
    sql = (
        replace_required(adapter_by_name(name).backfill_sql, target, bound, count=1)
        % _PARAMS
    )
    ctes = []
    # The synced-accounts list is ops state the query role cannot read; the
    # accounts that have mail are the same set, rebuilt from public rows for
    # every adapter that asks it (gmail_email, calendar_event).
    if "@gmail_sync_state" in sql:
        ctes.append(_BENCHMARK_ACCOUNTS)
        sql = replace_required(sql, "@gmail_sync_state", "benchmark_accounts")
    if name == "gmail_email":
        ctes.append(
            "benchmark_correspondents AS MATERIALIZED ("
            + gmail_correspondents_sql("benchmark_accounts") % {}
            + ")"
        )
        sql = replace_required(
            sql, "@timeline_gmail_correspondents", "benchmark_correspondents"
        )
    query = f"SELECT '{name}'::text adapter,event_id,priority::text FROM ({sql}) normalized"
    return ctes, query


def proposed_sql(payload, *, output="summary", namespace="public"):
    benchmark.validate_payload(payload)
    unsupported = set(payload["requirements"]) - supported_adapters()
    if unsupported:
        raise ValueError(
            "No proposed adapter SQL for: " + ", ".join(sorted(unsupported))
        )
    labels = payload["labels"]
    queries, ctes = [], []
    sessions = sorted(
        {
            tuple(r["event_id"].split("|")[:2])
            for r in labels
            if r["adapter"] in AGENT_ADAPTERS
        }
    )
    if sessions:
        sql = (
            replace_required(
                adapter_by_name("agent_session").backfill_sql,
                "FROM @ai_conversation_session_rollups r\n",
                f"FROM @ai_conversation_session_rollups r JOIN (VALUES {values(sessions)}) wanted(source,session_id) "
                "ON r.source=wanted.source AND r.session_id=wanted.session_id\n",
                count=1,
            )
            % _PARAMS
        )
        ctes.append("proposed_sessions AS MATERIALIZED (" + sql + ")")
        queries.append(
            "SELECT 'agent_session'::text adapter,event_id,priority::text FROM proposed_sessions"
        )
    for name in sorted(set(payload["requirements"]) - set(AGENT_ADAPTERS)):
        adapter_ctes, query = _bound_adapter_sql(name, labels)
        ctes += [cte for cte in adapter_ctes if cte not in ctes]
        queries.append(query)
    selected = sorted(
        {
            tuple(r["event_id"].split("|"))
            for r in labels
            if r["adapter"] == "agent_session_turn"
        }
    )
    if selected:
        sql = replace_required(
            adapter_by_name("agent_session_turn").backfill_sql,
            "FROM @ai_conversation_events e",
            f"FROM @ai_conversation_events e JOIN (VALUES {values(selected)}) wanted(source,session_id,seq) "
            "ON e.source=wanted.source AND e.session_id=wanted.session_id AND e.seq=wanted.seq::bigint",
            count=1,
        )
        sql = replace_required(
            sql,
            "LEFT JOIN @timeline_events sess",
            "LEFT JOIN proposed_sessions sess",
            count=1,
        )
        sql = (
            replace_required(
                sql, "ON sess.adapter = 'agent_session'", "ON TRUE", count=1
            )
            % _PARAMS
        )
        queries.append(
            f"SELECT 'agent_session_turn'::text adapter,event_id,priority::text FROM ({sql}) normalized"
        )
    ctes.append("proposed AS (" + " UNION ALL ".join(queries) + ")")
    return expand_relations(
        benchmark.benchmark_sql(
            payload, actual_relation="proposed", ctes=ctes, output=output
        ),
        namespace=namespace,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "command", choices=("sql", "publish-labels", "pull-labels", "measure")
    )
    parser.add_argument("--labels", type=Path, default=benchmark.DEFAULT_LABELS)
    parser.add_argument("--proposed", action="store_true")
    parser.add_argument(
        "--output", choices=("summary", "rows", "details"), default="summary"
    )
    args = parser.parse_args()
    if args.command == "sql":
        payload = benchmark.load_labels(args.labels)
        print(
            proposed_sql(payload, output=args.output)
            if args.proposed
            else expand_relations(benchmark.benchmark_sql(payload, output=args.output))
        )
        return
    from personal_data_warehouse.config import load_settings
    from personal_data_warehouse.warehouse import warehouse_from_settings

    warehouse = warehouse_from_settings(load_settings(require_gmail=False))
    try:
        if args.command != "pull-labels":
            warehouse.ensure_priority_benchmark_tables()
        if args.command == "publish-labels":
            print(
                "Published labels:",
                benchmark.publish_labels(warehouse, benchmark.load_labels(args.labels)),
            )
        elif args.command == "pull-labels":
            path = benchmark.assert_private_path(args.labels)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(
                json.dumps(benchmark.pull_labels(warehouse), indent=2) + "\n"
            )
        else:
            benchmark.measure(warehouse)
            print(
                json.dumps(
                    warehouse._query_dicts(
                        "SELECT * FROM @marts_timeline_priority_correctness"
                    ),
                    default=str,
                )
            )
    finally:
        warehouse.close()


if __name__ == "__main__":
    main()
