"""Reusable MongoDB queries for the analysis notebook and the dashboard.

Owner: Zahraa (database + analytics lead).

Each function will return a list of dicts (or a pandas DataFrame) ready to plot.
They map one-to-one to the questions in docs/questions.md and the metrics in
docs/metrics.md. NOT implemented yet.
"""

from __future__ import annotations


def top_sub_issues(db, start=None, end=None, limit: int = 10):
    """TODO: Q1 - most frequent sub-issues (count + share) in a date range."""
    raise NotImplementedError


def sub_issue_trend(db, sub_issues: list[str], freq: str = "month"):
    """TODO: Q2 - monthly counts for selected sub-issues."""
    raise NotImplementedError


def complaints_by_state(db, start=None, end=None):
    """TODO: Q3 - complaints per state (and per 100k residents once population is joined)."""
    raise NotImplementedError


def response_categories(db, start=None, end=None, state: str | None = None):
    """TODO: Q4 - share of each company response category, and the timely-response rate."""
    raise NotImplementedError
