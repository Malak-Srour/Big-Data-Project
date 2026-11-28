"""Pre-aggregated collections for the dashboard (step 4 of the daily batch).

The dashboard reads these small collections instead of scanning 1.2M complaints
on every click. They are rebuilt from `complaints` after every load.

Run:  docker compose exec pipeline python -m database.aggregates

Each section of docs/questions.md has its own builder, owned end to end by one
team member (see database/queries.py). A builder that is still a placeholder
(NotImplementedError) is reported as "skipped", so the finished ones still run.

Collections (each document also has `window_start`, `window_end`, `built_at`):
    A  agg_sub_issue_*        Zahraa
    B  agg_state              Q4: count + per 100k residents per state       Malak
       agg_state_issue_mix    Q5: issue share state vs national             Malak
    C  agg_response           Q6: response shares + relief, national + per state  Malak
       agg_timely             Q7: timely rate overall / per state / per month     Malak
       agg_response_by_issue  Q8: response shares + relief per issue              Malak
"""

from __future__ import annotations

from datetime import datetime, timezone

from database import queries


def _replace_collection(db, name: str, rows: list[dict], window, built_at) -> int:
    """Write rows to `name` in one swap: readers never see a half-built collection."""
    start, end = window
    tmp = f"{name}__tmp"
    db[tmp].drop()
    docs = [{**r, "window_start": start, "window_end": end, "built_at": built_at} for r in rows]
    if docs:
        db[tmp].insert_many(docs)
        db[tmp].rename(name, dropTarget=True)
    else:
        db[name].drop()
    return len(docs)


def build_sub_issue_aggregates(db, window, built_at) -> dict:
    """TODO (Zahraa): section A collections (Q1-Q3)."""
    raise NotImplementedError


def build_state_aggregates(db, window, built_at) -> dict:
    """Section B: agg_state (Q4) and agg_state_issue_mix (Q5)."""
    start, end = window
    return {
        "agg_state": _replace_collection(
            db, "agg_state", queries.complaints_by_state(db, start, end), window, built_at),
        "agg_state_issue_mix": _replace_collection(
            db, "agg_state_issue_mix", queries.issue_mix_vs_national(db, start, end),
            window, built_at),
    }


def build_response_aggregates(db, window, built_at) -> dict:
    """Section C: agg_response (Q6), agg_timely (Q7), agg_response_by_issue (Q8)."""
    start, end = window
    # Q6: one national row (state = None, scope "national") + one row per state.
    national = {"scope": "national", "state": None, **queries.response_categories(db, start, end)}
    per_state = [{"scope": "state", **r} for r in queries.responses_by_state(db, start, end)
                 if r["state"] is not None]
    # Q7: overall, by state and by month in one collection, told apart by `by`.
    timely = [{"by": by or "overall", **r}
              for by in (None, "state", "month")
              for r in queries.timely_rate(db, start, end, by=by)]
    return {
        "agg_response": _replace_collection(
            db, "agg_response", [national, *per_state], window, built_at),
        "agg_timely": _replace_collection(db, "agg_timely", timely, window, built_at),
        "agg_response_by_issue": _replace_collection(
            db, "agg_response_by_issue", queries.response_by_issue(db, start, end),
            window, built_at),
    }


BUILDERS = {
    "sub_issue": build_sub_issue_aggregates,
    "state": build_state_aggregates,
    "response": build_response_aggregates,
}


def build_aggregates(db) -> dict:
    """Run every builder on the same analysis window.

    Returns {"window": (start, end), "built": {collection: rows}, "skipped": [...]}.
    A builder that raises anything other than NotImplementedError stops the run.
    """
    window = queries.analysis_window(db)
    built_at = datetime.now(timezone.utc)
    result = {"window": window, "built": {}, "skipped": []}
    for name, builder in BUILDERS.items():
        try:
            result["built"].update(builder(db, window, built_at))
        except NotImplementedError:
            result["skipped"].append(name)
    return result


def main() -> int:
    from database.mongo_client import get_database

    result = build_aggregates(get_database())
    start, end = result["window"]
    print(f"[aggregates] window {start:%Y-%m-%d} .. {end:%Y-%m-%d} (end exclusive)")
    for collection, rows in result["built"].items():
        print(f"[aggregates] {collection}: {rows} rows")
    if result["skipped"]:
        print(f"[aggregates] not implemented yet, skipped: {', '.join(result['skipped'])}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
