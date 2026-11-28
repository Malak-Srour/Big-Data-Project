"""Index evidence: the same query with the planner's index vs. a forced collection scan.

Run (when no load or aggregates step is running):
    docker compose exec -T pipeline python -m database.index_evidence

For each query below we ask MongoDB to explain it with "executionStats" twice:
    1. as the planner chooses (normally one of our indexes, see load_mongo.py)
    2. with hint {"$natural": 1}  = "ignore every index, read the whole collection"
Each explain runs twice and only the second (warm cache) run is printed, so the
first run's disk reads do not distort the comparison. No index is dropped.

The printed Markdown table goes into docs/performance.md ("Index evidence").
"""

from __future__ import annotations

from database.mongo_client import get_database
from database.queries import COMPLAINTS, MONETARY, analysis_window


def representative_queries(start, end) -> list[tuple[str, list[dict]]]:
    """(description, aggregation pipeline) - the access patterns of database/queries.py."""
    window = {"date_received": {"$gte": start, "$lt": end}}
    return [
        # Q6 for one state (response_categories(state="TX")), Q4/Q5/Q7 use the same filter.
        ("Response mix for one state (TX) in the window",
         [{"$match": {**window, "state": "TX"}},
          {"$group": {"_id": "$company_response", "count": {"$sum": 1}}}]),
        # Q6/Q8: how many complaints got one response category in the window.
        (f"Count of '{MONETARY}' in the window",
         [{"$match": {**window, "company_response": MONETARY}},
          {"$count": "complaints"}]),
        # Every question starts with the plain window (complaints_by_state, overview, ...).
        ("Complaints per state, whole window",
         [{"$match": window},
          {"$group": {"_id": "$state", "count": {"$sum": 1}}}]),
    ]


def _find_key(node, key):
    """First value of `key` anywhere inside a nested explain document (or None)."""
    if isinstance(node, dict):
        if key in node:
            return node[key]
        children = node.values()
    elif isinstance(node, list):
        children = node
    else:
        return None
    for child in children:
        found = _find_key(child, key)
        if found is not None:
            return found
    return None


def _stages(plan) -> list[str]:
    """All stage names of a winning plan, top to bottom (e.g. ['GROUP', 'IXSCAN'])."""
    names = []
    while isinstance(plan, dict):
        if "stage" in plan:
            names.append(plan["stage"])
        plan = plan.get("inputStage") or plan.get("queryPlan") or (plan.get("inputStages") or [None])[0]
    return names


def explain(db, pipeline: list[dict], hint=None) -> dict:
    """Run explain("executionStats") on an aggregation; return the numbers we compare."""
    command = {"aggregate": COMPLAINTS, "pipeline": pipeline, "cursor": {}}
    if hint is not None:
        command["hint"] = hint
    result = None
    for _ in range(2):  # 1st run warms the cache, we keep the 2nd
        result = db.command("explain", command, verbosity="executionStats")
    stats = _find_key(result, "executionStats")
    plan = _find_key(result, "winningPlan")
    return {
        "plan": " > ".join(_stages(plan)) or "?",
        "index": _find_key(plan, "indexName") or "-",
        "nReturned": stats["nReturned"],
        "keys": stats["totalKeysExamined"],
        "docs": stats["totalDocsExamined"],
        "ms": stats["executionTimeMillis"],
    }


def main() -> int:
    db = get_database()
    start, end = analysis_window(db)
    total = db[COMPLAINTS].estimated_document_count()
    print(f"complaints: {total:,} documents; window {start:%Y-%m-%d} .. {end:%Y-%m-%d} (exclusive)\n")
    print("| Query | Plan | Winning plan (stages) | Index | nReturned | totalKeysExamined "
          "| totalDocsExamined | executionTimeMillis |")
    print("|---|---|---|---|---|---|---|---|")
    for name, pipeline in representative_queries(start, end):
        for label, hint in (("planner's choice", None), ("forced collection scan", {"$natural": 1})):
            r = explain(db, pipeline, hint)
            print(f"| {name} | {label} | {r['plan']} | `{r['index']}` | {r['nReturned']:,} "
                  f"| {r['keys']:,} | {r['docs']:,} | {r['ms']:,} |")
    print("\n(second run of each explain; times in milliseconds)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
