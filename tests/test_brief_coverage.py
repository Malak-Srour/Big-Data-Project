"""The brief coverage table: one source (dashboard/brief_coverage.json), no drift.

docs/brief_coverage.md must be exactly what dashboard/brief_coverage.py generates from
the JSON, and the JSON must use only the known groups and statuses, with a reason for
every row that is not done as the brief asks. Pure Python: runs in the pipeline container.
"""

from dashboard.brief_coverage import (GROUPS, HONEST_STATUSES, MARKDOWN_PATH, REQUIRED_STATUSES,
                                      counts, load_coverage, to_markdown)


def test_markdown_is_generated_from_the_json():
    expected = to_markdown(load_coverage())
    actual = MARKDOWN_PATH.read_text(encoding="utf-8").replace("\r\n", "\n")
    assert actual == expected, "docs/brief_coverage.md is out of date: run python -m dashboard.brief_coverage"


def test_rows_use_known_groups_and_statuses():
    rows = load_coverage()["rows"]
    for r in rows:
        assert r["group"] in GROUPS, r
        if r["group"] == "Required":
            assert r["status"] in REQUIRED_STATUSES, r
        elif r["group"] == "Optional":
            assert r["status"] == "Done", r
        else:
            assert r["status"] == "Extra", r
        assert r["section"].strip() and r["requirement"].strip(), r


def test_every_difference_is_explained():
    """Done differently / Not done / still to write: the note must say how and why."""
    for r in load_coverage()["rows"]:
        if r["status"] in HONEST_STATUSES:
            assert len(r["note"].strip()) > 20, r


def test_known_gaps_are_stated():
    """The gaps we know of stay visible (they must not be edited away by accident)."""
    data = load_coverage()
    n = counts(data["rows"])
    assert n[("Required", "Document still to write")] >= 2       # report + reflections
    summary = " ".join(data["summary_lines"])
    for words in ("403", "technical report", "reflections"):
        assert words in summary, words
