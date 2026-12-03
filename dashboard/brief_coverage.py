"""Brief coverage: what the course brief required, what we did differently, what we added.

One source of truth: dashboard/brief_coverage.json. This module
    * reads it (`load_coverage`) and counts the rows per group and status (`counts`),
      for the dashboard page pages/6_Project_scope.py (no MongoDB needed), and
    * writes docs/brief_coverage.md from it (`to_markdown`), so the document and the
      page always show the same table. tests/test_brief_coverage.py checks that the
      committed Markdown is exactly what this module generates.

Regenerate the Markdown after editing the JSON (from the repository root):
    python -m dashboard.brief_coverage
    docker compose exec -T pipeline python -m dashboard.brief_coverage   # same, in the container
"""

from __future__ import annotations

import json
from collections import Counter
from pathlib import Path

HERE = Path(__file__).resolve().parent
JSON_PATH = HERE / "brief_coverage.json"
MARKDOWN_PATH = HERE.parent / "docs" / "brief_coverage.md"

GROUPS = ["Required", "Optional", "Extra"]
REQUIRED_STATUSES = ["Done", "Done differently", "Not done", "Document still to write"]
STATUSES = REQUIRED_STATUSES + ["Extra"]
HONEST_STATUSES = ["Done differently", "Not done", "Document still to write"]
GROUP_TITLES = {
    "Required": "Required by the brief",
    "Optional": "Optional in the brief, done",
    "Extra": "Extra work by the team (not asked by the brief)",
}


def load_coverage(path: Path = JSON_PATH) -> dict:
    """The coverage file as a dict: title, checked_on, statuses, summary_lines, rows."""
    return json.loads(Path(path).read_text(encoding="utf-8"))


def counts(rows: list[dict]) -> Counter:
    """Number of rows per (group, status)."""
    return Counter((r["group"], r["status"]) for r in rows)


def _cell(text: str) -> str:
    """Table cell: no line breaks, a literal | escaped."""
    return " ".join(str(text or "").split()).replace("|", "\\|") or "–"


def to_markdown(data: dict) -> str:
    """docs/brief_coverage.md, generated from the JSON (do not edit the .md by hand)."""
    rows = data["rows"]
    n = counts(rows)
    required = [r for r in rows if r["group"] == "Required"]
    lines = [
        f"# {data['title']}",
        "",
        "<!-- Generated from dashboard/brief_coverage.json by `python -m dashboard.brief_coverage`."
        " Edit the JSON, not this file. -->",
        "",
        f"Checked against the code, the tests and the real data on {data['checked_on']}. The same "
        "table is shown in the dashboard on the page **Project scope** "
        "(`dashboard/pages/6_Project_scope.py`).",
        "",
        "Status words:",
        "",
    ]
    lines += [f"- **{status}**: {text}" for status, text in data["statuses"].items()]
    lines += [
        "",
        "## Summary",
        "",
        "| Group | " + " | ".join(STATUSES) + " | Rows |",
        "|---|" + "---|" * (len(STATUSES) + 1),
    ]
    for group in GROUPS:
        cells = [str(n[(group, s)]) if n[(group, s)] else "–" for s in STATUSES]
        total = sum(n[(group, s)] for s in STATUSES)
        lines.append(f"| {GROUP_TITLES[group]} | " + " | ".join(cells) + f" | {total} |")
    lines += [
        "",
        f"Of the {len(required)} required rows, {n[('Required', 'Done')]} are done as asked, "
        f"{n[('Required', 'Done differently')]} are done differently, "
        f"{n[('Required', 'Not done')]} is not done and "
        f"{n[('Required', 'Document still to write')]} are documents still to write.",
        "",
        "## What is done differently or not done (read this first)",
        "",
    ]
    lines += [f"- {line}" for line in data["summary_lines"]]
    lines += ["", "Every row with one of these statuses:", "",
              "| Brief section | Requirement | Status | How and why |", "|---|---|---|---|"]
    for r in required:
        if r["status"] in HONEST_STATUSES:
            lines.append(f"| {_cell(r['section'])} | {_cell(r['requirement'])} | "
                         f"**{r['status']}** | {_cell(r['note'])} |")
    for group in GROUPS:
        lines += ["", f"## {GROUP_TITLES[group]}", ""]
        if group == "Extra":
            lines += ["| Area | What we added | Where | Evidence |", "|---|---|---|---|"]
            for r in rows:
                if r["group"] == group:
                    lines.append(f"| {_cell(r['section'])} | {_cell(r['requirement'])} | "
                                 f"{_cell(r['where'])} | {_cell(r['note'])} |")
            continue
        lines += ["| Brief section | What the brief asks | Where it is in the project | Status | Note |",
                  "|---|---|---|---|---|"]
        for r in rows:
            if r["group"] == group:
                lines.append(f"| {_cell(r['section'])} | {_cell(r['requirement'])} | "
                             f"{_cell(r['where'])} | **{r['status']}** | {_cell(r['note'])} |")
    return "\n".join(lines) + "\n"


def write_markdown(data: dict | None = None, path: Path = MARKDOWN_PATH) -> Path:
    """Write docs/brief_coverage.md from the JSON. Returns the path."""
    Path(path).write_text(to_markdown(data or load_coverage()), encoding="utf-8", newline="\n")
    return Path(path)


if __name__ == "__main__":
    print(f"wrote {write_markdown()}")
