"""Tests for dashboard/explorer_logic.py: the Explorer's filters and measures.

Plain pandas on a small hand-made cube (same columns as agg_cube_monthly), so every
expected number can be checked on paper. No MongoDB, no Streamlit: runs in the
pipeline container with the other tests and in the dashboard container.
Run:  docker compose exec -T pipeline pytest -v tests/test_dashboard_logic.py
"""

import pandas as pd
import pytest

from dashboard import explorer_logic as logic
from database.queries import IN_PROGRESS, MONETARY, NON_MONETARY, summarize_responses


def row(month, state, issue, debt, channel, n, *, timely=None, known=None, expl=0, nonmon=0,
        mon=0, untimely=0, other=0, progress=0, none=0, lag_sum=0, lag_n=None, in_window=True):
    """One cube row; by default every complaint is timely, known and has a lag of 0."""
    return {"year_month": month, "state": state, "issue": issue, "sub_product": debt,
            "submitted_via": channel, "complaints": n,
            "timely_yes": n if timely is None else timely, "timely_known": n if known is None else known,
            "resp_explanation": expl, "resp_non_monetary_relief": nonmon,
            "resp_monetary_relief": mon, "resp_untimely": untimely, "resp_other": other,
            "resp_in_progress": progress, "resp_none": none,
            "lag_sum": lag_sum, "lag_n": n if lag_n is None else lag_n, "in_window": in_window}


# By hand: in the window (2024-01 .. 2024-03) 400 complaints:
#   TX 300 (Jan 200, Mar 100), CA 60 (Feb), no state 40 (Jan)
#   issues: Debt not owed 300, Communication 60, no issue 40
#   responses: explanation 250, non-monetary 70, monetary 10, untimely 10, other 10
#              -> 350 final; in progress 30; none 20; relief = 80 / 350 = 22.86 %
#   timely: 360 yes of 380 known -> 94.74 %;  lag: sum 380 over 380 -> mean 1.0
#   + 2023-12 (before the window, old format) and 2024-04 (after it, incomplete)
ROWS = [
    row("2024-01", "TX", "Debt not owed", "Medical debt", "Web", 200, timely=190, known=200,
        expl=150, nonmon=30, mon=10, progress=10, lag_sum=200),
    row("2024-01", None, None, "Medical debt", "Phone", 40, timely=30, known=30, expl=20,
        untimely=10, progress=5, none=5, lag_sum=40, lag_n=30),
    row("2024-02", "CA", "Communication", "Auto debt", None, 60, timely=50, known=60, expl=30,
        nonmon=20, other=10, lag_sum=60, lag_n=60),
    row("2024-03", "TX", "Debt not owed", "Auto debt", "Web", 100, timely=90, known=90, expl=50,
        nonmon=20, progress=15, none=15, lag_sum=80, lag_n=90),
    row("2023-12", "TX", "Cont'd attempts", "Medical", "Web", 50, expl=50, in_window=False),
    row("2024-04", "TX", "Debt not owed", "Medical debt", "Web", 5, expl=5, in_window=False),
]
WINDOW = ("2024-01", "2024-03")


@pytest.fixture()
def cube():
    return logic.prepare(pd.DataFrame(ROWS))


def select(cube, start=WINDOW[0], end=WINDOW[1], **values):
    return logic.apply_filters(cube, logic.Selection(start, end, values))


# ---------------------------------------------------------------------------
# Filter options
# ---------------------------------------------------------------------------

def test_month_options_and_default_range_is_the_analysis_window(cube):
    assert logic.month_options(cube) == ["2023-12", "2024-01", "2024-02", "2024-03", "2024-04"]
    assert logic.default_range(cube) == WINDOW


def test_default_range_without_in_window_rows_uses_all_months(cube):
    cube["in_window"] = False
    assert logic.default_range(cube) == ("2023-12", "2024-04")


def test_filter_options_largest_first_and_not_recorded_last(cube):
    assert logic.filter_options(cube, "state") == ["TX", "CA", logic.NOT_RECORDED]
    assert logic.filter_options(cube, "submitted_via") == ["Web", "Phone", logic.NOT_RECORDED]
    assert logic.NOT_RECORDED not in logic.filter_options(cube, "sub_product")


def test_prepare_fills_missing_columns_with_zero_and_null():
    frame = logic.prepare(pd.DataFrame([{"year_month": "2024-01", "complaints": 3}]))
    assert frame["resp_monetary_relief"].tolist() == [0]
    assert frame["state"].isna().all()
    assert not frame["in_window"].any()


# ---------------------------------------------------------------------------
# Empty selection, invalid date range, missing category (brief section 14)
# ---------------------------------------------------------------------------

def test_empty_selection_means_all_values(cube):
    result = select(cube, state=[], issue=[], sub_product=[], submitted_via=[])
    assert result.error is None
    assert logic.kpis(result.rows)["complaints"] == 400


def test_reversed_date_range_gives_a_message_not_an_exception(cube):
    result = select(cube, start="2024-03", end="2024-01")
    assert result.rows.empty
    assert "after the last month" in result.error


@pytest.mark.parametrize("start, end", [("2019-01", "2024-03"), ("2024-01", None), ("", "2024-03")])
def test_unknown_or_missing_month_gives_a_message(cube, start, end):
    result = select(cube, start=start, end=end)
    assert result.rows.empty and result.error


def test_no_data_at_all_gives_a_message():
    result = logic.apply_filters(logic.prepare(pd.DataFrame(ROWS).iloc[0:0]),
                                 logic.Selection("2024-01", "2024-03"))
    assert result.error == "There is no monthly data to filter yet."


def test_category_without_rows_gives_zero_rows_and_no_crash(cube):
    result = select(cube, state=["WY"])
    assert result.error is None and result.rows.empty
    k = logic.kpis(result.rows)
    assert k["complaints"] == 0
    assert k["timely_pct"] is None and k["relief_pct"] is None and k["mean_lag_days"] is None
    assert logic.composition(result.rows, "issue")[0].empty
    assert logic.responses(result.rows).empty
    assert logic.by_month(result.rows, *WINDOW)["complaints"].tolist() == [0, 0, 0]


def test_values_or_within_a_dimension_and_and_between_dimensions(cube):
    assert logic.kpis(select(cube, state=["TX", "CA"]).rows)["complaints"] == 360
    assert logic.kpis(select(cube, state=["TX"], sub_product=["Auto debt"]).rows)[
        "complaints"] == 100


def test_not_recorded_selects_the_null_group(cube):
    assert logic.kpis(select(cube, state=[logic.NOT_RECORDED]).rows)["complaints"] == 40
    assert logic.kpis(select(cube, submitted_via=["Phone", logic.NOT_RECORDED]).rows)[
        "complaints"] == 100


def test_range_outside_the_window_is_allowed_and_noted(cube):
    result = select(cube, start="2023-12", end="2024-04")
    assert logic.kpis(result.rows)["complaints"] == 455
    notes = logic.range_notes("2023-12", "2024-04", WINDOW)
    assert len(notes) == 1 and "incomplete" in notes[0]  # 2023-12 is after 2017-05
    notes = logic.range_notes("2016-01", "2024-03", WINDOW)
    assert len(notes) == 1 and "2017-05" in notes[0]
    assert logic.range_notes(*WINDOW, WINDOW) == []


# ---------------------------------------------------------------------------
# Measures
# ---------------------------------------------------------------------------

def test_kpis_by_hand(cube):
    k = logic.kpis(select(cube).rows)
    assert k["complaints"] == 400
    assert k["timely_known"] == 380 and k["timely_unknown"] == 20
    assert k["timely_pct"] == 94.74
    assert k["final_responses"] == 350 and k["in_progress"] == 30 and k["no_response"] == 20
    assert k["relief_pct"] == 22.86 and k["monetary_relief_pct"] == 2.86
    assert k["with_lag"] == 380 and k["without_sent_date"] == 20
    assert k["mean_lag_days"] == 1.0


def test_relief_rate_matches_the_responses_page_definition(cube):
    """Same numbers as database.queries.summarize_responses (Responses page, M9)."""
    s = select(cube).rows.sum(numeric_only=True)
    counts = {"Closed with explanation": s["resp_explanation"], NON_MONETARY:
              s["resp_non_monetary_relief"], MONETARY: s["resp_monetary_relief"],
              "Untimely response": s["resp_untimely"], "Closed": s["resp_other"],
              IN_PROGRESS: s["resp_in_progress"], None: s["resp_none"]}
    expected = summarize_responses({k: int(v) for k, v in counts.items()})
    k = logic.kpis(select(cube).rows)
    assert k["relief_pct"] == expected["relief_pct"]
    assert k["final_responses"] == expected["final_responses"]
    assert k["in_progress"] == expected["in_progress"]


def test_small_selection_hides_rates(cube):
    k = logic.kpis(select(cube, state=["CA"]).rows)  # 60 complaints < 100 (R5)
    assert k["complaints"] == 60
    assert k["timely_pct"] is None and k["relief_pct"] is None and k["mean_lag_days"] is None
    assert logic.kpis(select(cube, state=["CA"]).rows, min_group=0)["timely_pct"] == 83.33


def test_by_month_fills_missing_months_and_applies_r5(cube):
    series = logic.by_month(select(cube, state=["TX"]).rows, *WINDOW)
    assert series["month"].tolist() == ["2024-01", "2024-02", "2024-03"]
    assert series["complaints"].tolist() == [200, 0, 100]
    assert series["timely_pct"].tolist()[0] == 95.0
    assert pd.isna(series["timely_pct"].tolist()[1])  # no complaints that month
    lag = series["mean_lag_days"].tolist()
    assert lag[0] == 1.0 and pd.isna(lag[1]) and pd.isna(lag[2])  # March: 90 with lag < 100
    assert logic.by_month(select(cube).rows, "2024-03", "2024-01").empty


def test_composition_reports_nulls_apart(cube):
    table, without = logic.composition(select(cube).rows, "issue")
    assert without == 40
    assert table["issue"].tolist() == ["Debt not owed", "Communication"]
    assert table["complaints"].tolist() == [300, 60]
    assert table["share_pct"].tolist() == [83.33, 16.67]
    small, _ = logic.composition(select(cube, state=["CA"]).rows, "issue")
    assert small["share_pct"].isna().all()  # 60 complaints < 100 (R5)


def test_by_state_per_100k_only_with_a_population(cube):
    table, without = logic.by_state(select(cube).rows, {"TX": 30_000_000})
    assert without == 40
    tx = table.set_index("state").loc["TX"]
    assert tx["per_100k"] == 1.0
    assert pd.isna(table.set_index("state").loc["CA", "per_100k"])


def test_responses_fixed_order_and_final_responses_denominator(cube):
    table = logic.responses(select(cube).rows)
    assert table["response"].tolist() == list(logic.FINAL_RESPONSES.values())
    assert table["complaints"].sum() == 350
    assert table.set_index("response")["share_pct"]["Closed with explanation"] == 71.43


def test_functions_are_safe_on_an_empty_cube():
    empty = logic.prepare(pd.DataFrame())
    assert logic.month_options(empty) == []
    assert logic.default_range(empty) is None
    assert logic.filter_options(empty, "state") == []
    assert logic.kpis(empty)["complaints"] == 0
    assert logic.composition(empty, "state")[0].empty
    assert logic.by_state(empty, {})[0].empty
