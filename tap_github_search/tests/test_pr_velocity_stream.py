from __future__ import annotations

import base64
from datetime import datetime, timedelta
import json
import logging
import random
import re
from unittest.mock import patch

from tap_github_search.pr_velocity_stream import ConfigurablePrVelocityStream
from tap_github_search.search_count_streams import (
    NODES_THRESHOLD,
    create_configurable_streams,
)
from tap_github_search.tap import TapGitHubSearch


DEFAULT_API_BASE_URL = "https://api.github.com"


class _DummyTap:
    config: dict = {}
    state: dict = {}
    logger = logging.getLogger("dummy_tap")
    metrics_logger = logging.getLogger("dummy_metrics")
    name = "dummy_tap"
    initialized_at = 0
    rate_limit_buffer = 0

    def setup_mapper(self):
        pass


class _GraphqlResponse:
    def __init__(self, *, nodes, has_next=False, end_cursor=None):
        self.payload = {
            "data": {
                "search": {
                    "nodes": nodes,
                    "pageInfo": {"hasNextPage": has_next, "endCursor": end_cursor},
                }
            }
        }

    def json(self):
        return self.payload


def _mk_velocity(*, markers=None, reviewer="", instance="github_com", max_pr_age_days=None):
    stream_config = {
        "name": "pr_velocity",
        "query_template": "org:{org} type:pr is:closed closed:{start}..{end}",
        "mode": "pr_velocity",
        "markers": markers or [],
        "reviewer_clause": reviewer,
        "max_pr_age_days": max_pr_age_days,
    }
    stream = ConfigurablePrVelocityStream(stream_config, _DummyTap())
    stream._search_cfg = {
        "search": {
            "scope": {
                "api_url_base": DEFAULT_API_BASE_URL,
                "orgs": ["example-org"],
                "instance": instance,
            },
            "backfill": {"start_month": "2026-04"},
        }
    }
    return stream


def test_dispatches_pr_velocity_mode():
    tap = _DummyTap()
    config = {
        "search": {
            "streams": [{
                "name": "pr_velocity",
                "query_template": "org:{org} type:pr is:closed closed:{start}..{end}",
                "mode": "pr_velocity",
            }],
            "scope": {"api_url_base": DEFAULT_API_BASE_URL, "orgs": ["example-org"]},
            "backfill": {"start_month": "2026-04"},
        }
    }
    streams = create_configurable_streams(tap, config_override=config)
    assert len(streams) == 1
    assert type(streams[0]) is ConfigurablePrVelocityStream


def test_create_configurable_streams_passes_max_pr_age_days_through():
    tap = _DummyTap()
    config = {
        "search": {
            "streams": [{
                "name": "pr_velocity",
                "query_template": "org:{org} type:pr is:closed closed:{start}..{end}",
                "mode": "pr_velocity",
                "max_pr_age_days": 365,
            }],
            "scope": {"api_url_base": DEFAULT_API_BASE_URL, "orgs": ["example-org"]},
            "backfill": {"start_month": "2026-04"},
        }
    }
    streams = create_configurable_streams(tap, config_override=config)
    assert streams[0].max_pr_age_days == 365


def test_process_window_sets_minimal_fields_and_ai_flags():
    stream = _mk_velocity(
        markers=['"AI marker"', "assistant-marker"],
        reviewer="reviewed-by:review-bot",
    )
    nodes = [
        {
            "number": 1,
            "repository": {"nameWithOwner": "example-org/example-repo", "name": "example-repo"},
            "createdAt": "2026-04-01T00:00:00Z",
            "closedAt": "2026-04-01T01:00:00Z",
            "mergedAt": "2026-04-01T01:00:00Z",
            "author": {"login": "author-one"},
            "bodyText": "Contains the AI marker.",
        },
        {
            "number": 2,
            "repository": {"nameWithOwner": "example-org/example-repo", "name": "example-repo"},
            "createdAt": "2026-04-01T00:00:00Z",
            "closedAt": "2026-04-01T02:00:00Z",
            "mergedAt": None,
            "author": None,
            "bodyText": "Hand-authored PR.",
        },
    ]

    with patch.object(stream, "_iter_pr_nodes", return_value=iter(nodes)), \
         patch.object(stream, "_collect_pr_ids", return_value={"example-org/example-repo#2"}):
        rows = list(stream._process_window(
            "org:example-org type:pr is:closed closed:2026-04-01..2026-04-01",
            DEFAULT_API_BASE_URL,
            "github_com",
            "example-org",
            "2026-04",
            "now",
            stream.stream_config["markers"],
            stream.stream_config["reviewer_clause"],
        ))

    assert set(rows[0]) == {
        "instance", "org_", "repo", "pr_number", "author_login", "created_at",
        "closed_at", "merged_at", "hours_to_close", "outcome",
        "is_ai_authored", "is_ai_reviewed", "month", "synced_at",
    }
    assert rows[0]["org_"] == "example-org"
    assert rows[0]["hours_to_close"] == 1.0
    assert rows[0]["is_ai_authored"] is True
    assert rows[0]["is_ai_reviewed"] is False
    assert rows[1]["outcome"] == "closed_unmerged"
    assert rows[1]["author_login"] is None
    assert rows[1]["is_ai_reviewed"] is True


def test_iter_pr_nodes_uses_end_cursor_for_next_page():
    stream = _mk_velocity()
    first_node = {
        "number": 1,
        "repository": {"nameWithOwner": "example-org/example-repo"},
    }
    second_node = {
        "number": 2,
        "repository": {"nameWithOwner": "example-org/example-repo"},
    }

    with patch.object(
        stream,
        "_make_graphql_request",
        side_effect=[
            _GraphqlResponse(
                nodes=[first_node], has_next=True, end_cursor="cursor-one"
            ),
            _GraphqlResponse(nodes=[second_node], has_next=False, end_cursor=None),
        ],
    ) as fake_request:
        rows = list(
            stream._iter_pr_nodes(
                "org:example-org type:pr is:closed closed:2026-04-01..2026-04-30",
                DEFAULT_API_BASE_URL,
            )
        )

    assert rows == [first_node, second_node]
    assert fake_request.call_args_list[0][0][1]["after"] is None
    assert fake_request.call_args_list[1][0][1]["after"] == "cursor-one"


def test_collect_pr_ids_uses_end_cursor_for_next_page():
    stream = _mk_velocity()
    first_node = {
        "number": 1,
        "repository": {"nameWithOwner": "example-org/example-repo"},
    }
    second_node = {
        "number": 2,
        "repository": {"nameWithOwner": "example-org/example-repo"},
    }

    with patch.object(
        stream,
        "_make_graphql_request",
        side_effect=[
            _GraphqlResponse(
                nodes=[first_node], has_next=True, end_cursor="cursor-one"
            ),
            _GraphqlResponse(nodes=[second_node], has_next=False, end_cursor=None),
        ],
    ) as fake_request:
        ids = stream._collect_pr_ids(
            "org:example-org type:pr is:closed reviewed-by:review-bot",
            DEFAULT_API_BASE_URL,
        )

    assert ids == {"example-org/example-repo#1", "example-org/example-repo#2"}
    assert fake_request.call_args_list[0][0][1]["after"] is None
    assert fake_request.call_args_list[1][0][1]["after"] == "cursor-one"


def test_get_records_emits_json_serializable_synced_at():
    stream = _mk_velocity()
    node = {
        "number": 1,
        "repository": {"nameWithOwner": "example-org/example-repo", "name": "example-repo"},
        "createdAt": "2026-04-01T00:00:00Z",
        "closedAt": "2026-04-01T01:00:00Z",
        "mergedAt": "2026-04-01T01:00:00Z",
        "author": {"login": "author-one"},
        "bodyText": "",
    }

    with patch.object(stream, "_search_aggregate_count", return_value=1), \
         patch.object(stream, "_iter_pr_nodes", return_value=iter([node])):
        row = next(stream.get_records({
            "org": "example-org",
            "month": "2026-04",
            "search_query": "org:example-org type:pr is:closed closed:2026-04-01..2026-04-30",
            "api_url_base": DEFAULT_API_BASE_URL,
        }))

    assert isinstance(row["synced_at"], str)
    assert row["synced_at"].endswith("Z")
    assert datetime.fromisoformat(row["synced_at"].replace("Z", "+00:00")).tzinfo is not None
    json.dumps(row)


def test_get_records_day_slices_when_month_exceeds_search_cap():
    stream = _mk_velocity()
    with patch.object(stream, "_search_aggregate_count", side_effect=[NODES_THRESHOLD + 1] + [5] * 30), \
         patch.object(stream, "_process_window", return_value=[]) as fake_process:
        list(stream.get_records({
            "org": "example-org",
            "month": "2026-04",
            "search_query": "org:example-org type:pr is:closed closed:2026-04-01..2026-04-30",
            "api_url_base": DEFAULT_API_BASE_URL,
        }))

    assert fake_process.call_count == 30
    assert "closed:2026-04-01..2026-04-01" in fake_process.call_args_list[0][0][0]


def test_get_records_appends_created_floor_when_max_pr_age_days_set():
    stream = _mk_velocity(max_pr_age_days=365)
    with patch.object(stream, "_search_aggregate_count", side_effect=[NODES_THRESHOLD + 1] + [5] * 30), \
         patch.object(stream, "_process_window", return_value=[]) as fake_process:
        list(stream.get_records({
            "org": "example-org",
            "month": "2026-04",
            "search_query": "org:example-org type:pr is:closed closed:2026-04-01..2026-04-30",
            "api_url_base": DEFAULT_API_BASE_URL,
        }))

    # Floor anchored to the close month start; day slices carry the same floor.
    assert fake_process.call_args_list[0][0][0] == (
        "org:example-org type:pr is:closed closed:2026-04-01..2026-04-01 created:>=2025-04-01"
    )


def test_get_records_leaves_query_unchanged_without_max_pr_age_days():
    stream = _mk_velocity()
    with patch.object(stream, "_search_aggregate_count", return_value=5), \
         patch.object(stream, "_process_window", return_value=[]) as fake_process:
        list(stream.get_records({
            "org": "example-org",
            "month": "2026-04",
            "search_query": "org:example-org type:pr is:closed closed:2026-04-01..2026-04-30",
            "api_url_base": DEFAULT_API_BASE_URL,
        }))

    assert fake_process.call_args_list[0][0][0] == (
        "org:example-org type:pr is:closed closed:2026-04-01..2026-04-30"
    )


_MONTH_PARTITION = {
    "org": "example-org",
    "month": "2026-04",
    "search_query": "org:example-org type:pr is:closed closed:2026-04-01..2026-04-30",
    "api_url_base": DEFAULT_API_BASE_URL,
}


def test_get_records_splits_over_cap_day_by_time_of_day():
    stream = _mk_velocity(max_pr_age_days=365)

    def fake_count(query, _api_url_base):
        if "closed:2026-04-01..2026-04-30" in query:
            return NODES_THRESHOLD + 500
        if "closed:2026-04-02..2026-04-02" in query:
            return NODES_THRESHOLD + 61
        if "closed:2026-04-02T00:00:00Z..2026-04-02T11:59:59Z" in query:
            return NODES_THRESHOLD + 1
        if "closed:2026-04-02T" in query:
            return 30
        return 5

    with patch.object(stream, "_search_aggregate_count", side_effect=fake_count), \
         patch.object(stream, "_process_window", return_value=[]) as fake_process:
        list(stream.get_records(dict(_MONTH_PARTITION)))

    queries = [call[0][0] for call in fake_process.call_args_list]
    busy_day = [q for q in queries if "2026-04-02" in q]
    # Morning half is over the cap and gets bisected again; afternoon half fits.
    assert busy_day == [
        "org:example-org type:pr is:closed "
        "closed:2026-04-02T00:00:00Z..2026-04-02T05:59:59Z created:>=2025-04-01",
        "org:example-org type:pr is:closed "
        "closed:2026-04-02T06:00:00Z..2026-04-02T11:59:59Z created:>=2025-04-01",
        "org:example-org type:pr is:closed "
        "closed:2026-04-02T12:00:00Z..2026-04-02T23:59:59Z created:>=2025-04-01",
    ]
    # Other days keep their plain day windows.
    assert len(queries) == 29 + 3
    assert "closed:2026-04-01..2026-04-01" in queries[0]


def test_get_records_skips_empty_days_and_sub_windows():
    stream = _mk_velocity()

    def fake_count(query, _api_url_base):
        if "closed:2026-04-01..2026-04-30" in query:
            return NODES_THRESHOLD + 1
        if "closed:2026-04-02..2026-04-02" in query:
            return NODES_THRESHOLD + 1
        if "closed:2026-04-02T00:00:00Z" in query:
            return 0
        if "closed:2026-04-02T12:00:00Z" in query:
            return NODES_THRESHOLD
        return 0

    with patch.object(stream, "_search_aggregate_count", side_effect=fake_count), \
         patch.object(stream, "_process_window", return_value=[]) as fake_process:
        list(stream.get_records(dict(_MONTH_PARTITION)))

    assert [call[0][0] for call in fake_process.call_args_list] == [
        "org:example-org type:pr is:closed closed:2026-04-02T12:00:00Z..2026-04-02T23:59:59Z"
    ]


def test_get_records_fails_when_single_second_exceeds_search_cap():
    stream = _mk_velocity()
    with patch.object(stream, "_search_aggregate_count", return_value=NODES_THRESHOLD + 1):
        try:
            list(stream.get_records(dict(_MONTH_PARTITION)))
        except RuntimeError as exc:
            assert "exceeds GitHub search cap" in str(exc)
            assert "GitHub GraphQL search returns at most" in str(exc)
            assert "repo-scoped" in str(exc)
            assert "closed:2026-04-01T00:00:00Z..2026-04-01T00:00:00Z" in str(exc)
        else:
            raise AssertionError("expected an unsplittable over-cap window to fail")


def test_get_records_fails_when_over_cap_query_has_no_closed_clause():
    stream = _mk_velocity()
    partition = dict(_MONTH_PARTITION, search_query="org:example-org type:pr is:closed")
    with patch.object(stream, "_search_aggregate_count", return_value=NODES_THRESHOLD + 1) as fake_count:
        try:
            list(stream.get_records(partition))
        except RuntimeError as exc:
            assert "exceeds GitHub search cap" in str(exc)
            assert "Query: org:example-org type:pr is:closed" in str(exc)
        else:
            raise AssertionError("expected an over-cap query without a closed: clause to fail")

    # Nothing to split on, so it fails without issuing further count queries.
    assert fake_count.call_count == 1


def test_closed_clause_uses_plain_dates_only_for_whole_days():
    render = ConfigurablePrVelocityStream._closed_clause
    assert render(datetime(2026, 4, 2), datetime(2026, 4, 2, 23, 59, 59)) == "closed:2026-04-02..2026-04-02"
    assert render(datetime(2026, 4, 1), datetime(2026, 4, 30, 23, 59, 59)) == "closed:2026-04-01..2026-04-30"
    assert render(datetime(2026, 4, 2), datetime(2026, 4, 2, 11, 59, 59)) == (
        "closed:2026-04-02T00:00:00Z..2026-04-02T11:59:59Z"
    )
    assert render(datetime(2026, 4, 2, 12), datetime(2026, 4, 2, 23, 59, 59)) == (
        "closed:2026-04-02T12:00:00Z..2026-04-02T23:59:59Z"
    )


_TS_WINDOW_RE = re.compile(r"closed:(\S+?)\.\.(\S+)")


def _window_bounds(query):
    """Parse the closed: window of a generated query back into datetimes (test helper)."""
    start_text, end_text = _TS_WINDOW_RE.search(query).groups()
    if "T" in start_text:
        fmt = "%Y-%m-%dT%H:%M:%SZ"
        return datetime.strptime(start_text, fmt), datetime.strptime(end_text, fmt)
    start = datetime.strptime(start_text, "%Y-%m-%d")
    end = datetime.strptime(end_text, "%Y-%m-%d") + timedelta(days=1, seconds=-1)
    return start, end


def test_capped_windows_cover_every_pr_exactly_once():
    stream = _mk_velocity()
    day_start = datetime(2026, 4, 2)
    day_end = datetime(2026, 4, 2, 23, 59, 59)
    rng = random.Random(0)
    # 2500 PRs spread over the day plus a 3000-PR burst inside one minute, so the
    # bisection has to go deep and through odd-length windows.
    closed_times = [day_start + timedelta(seconds=rng.randrange(86400)) for _ in range(2500)]
    closed_times += [datetime(2026, 4, 2, 12, 0, second) for second in range(60) for _ in range(50)]

    def fake_count(query, _api_url_base):
        lo, hi = _window_bounds(query)
        return sum(lo <= closed <= hi for closed in closed_times)

    def render_query(start, end):
        return f"org:example-org type:pr is:closed {stream._closed_clause(start, end)}"

    with patch.object(stream, "_search_aggregate_count", side_effect=fake_count):
        queries = list(stream._iter_capped_queries(render_query, day_start, day_end, DEFAULT_API_BASE_URL))

    windows = [_window_bounds(query) for query in queries]
    assert len(windows) > 2
    assert all(day_start <= lo <= hi <= day_end for lo, hi in windows)
    # In order and never overlapping.
    assert all(prev_hi < lo for (_, prev_hi), (lo, _) in zip(windows, windows[1:]))
    # Every window fits the cap and every PR lands in exactly one of them.
    counts = [sum(lo <= closed <= hi for closed in closed_times) for lo, hi in windows]
    assert all(0 < count <= NODES_THRESHOLD for count in counts)
    assert sum(counts) == len(closed_times)


def test_get_records_emits_rows_from_time_of_day_windows():
    reviewer = "reviewed-by:review-bot"
    stream = _mk_velocity(reviewer=reviewer)
    base = "org:example-org type:pr is:closed"
    morning = f"{base} closed:2026-04-02T00:00:00Z..2026-04-02T11:59:59Z"
    afternoon = f"{base} closed:2026-04-02T12:00:00Z..2026-04-02T23:59:59Z"

    def node(number, closed_at):
        return {
            "number": number,
            "repository": {"nameWithOwner": "example-org/example-repo", "name": "example-repo"},
            "createdAt": "2026-04-01T00:00:00Z",
            "closedAt": closed_at,
            "mergedAt": closed_at,
            "author": {"login": "author-one"},
            "bodyText": "",
        }

    counts = {
        f"{base} closed:2026-04-01..2026-04-30": NODES_THRESHOLD + 2,
        f"{base} closed:2026-04-02..2026-04-02": NODES_THRESHOLD + 2,
        morning: 1,
        afternoon: NODES_THRESHOLD,
    }
    nodes_by_query = {
        morning: [node(1, "2026-04-02T03:00:00Z")],
        afternoon: [node(2, "2026-04-02T15:00:00Z")],
    }
    reviewed_by_query = {
        f"{morning} {reviewer}": set(),
        f"{afternoon} {reviewer}": {"example-org/example-repo#2"},
    }

    with patch.object(stream, "_search_aggregate_count", side_effect=lambda query, _: counts.get(query, 0)), \
         patch.object(stream, "_iter_pr_nodes", side_effect=lambda query, _: iter(nodes_by_query[query])), \
         patch.object(stream, "_collect_pr_ids", side_effect=lambda query, _: reviewed_by_query[query]):
        rows = list(stream.get_records(dict(_MONTH_PARTITION)))

    assert [(row["pr_number"], row["closed_at"], row["is_ai_reviewed"]) for row in rows] == [
        (1, "2026-04-02T03:00:00Z", False),
        (2, "2026-04-02T15:00:00Z", True),
    ]
    assert {row["month"] for row in rows} == {"2026-04"}


def test_b64_config_overrides_existing_search_config(monkeypatch):
    env_search = {
        "streams": [{
            "name": "pr_velocity",
            "query_template": "org:{org} type:pr is:closed closed:{start}..{end}",
            "mode": "pr_velocity",
        }],
        "scope": {"api_url_base": DEFAULT_API_BASE_URL, "orgs": ["example-env-org"]},
        "backfill": {"start_month": "2026-04"},
    }
    encoded = base64.b64encode(json.dumps(env_search).encode()).decode()
    monkeypatch.setenv("TAP_GITHUB_SEARCH_CONFIG_B64", encoded)

    tap = TapGitHubSearch(config={"search": {"streams": []}})
    streams = tap.discover_streams()

    assert isinstance(streams[0], ConfigurablePrVelocityStream)
    assert streams[0]._search_cfg["search"]["scope"]["orgs"] == ["example-env-org"]
