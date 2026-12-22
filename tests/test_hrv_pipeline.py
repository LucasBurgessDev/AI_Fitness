import os
import sys

import pytest

pytest.importorskip("pandas")
pytest.importorskip("garminconnect")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "pipeline"))


class Api:
    def __init__(self, **summary):
        self.summary = summary

    def get_hrv_data(self, day):
        return {"hrvSummary": {"status": "BALANCED", **self.summary}}


def test_night_and_week_are_kept_apart():
    from garmin_stats_daily import _fetch_hrv
    r = _fetch_hrv(Api(weeklyAvg=69, lastNightAvg=41), "2026-12-04")
    assert (r["hrv_avg"], r["hrv_last_night"]) == (69, 41)
    assert _fetch_hrv(Api(weeklyAvg=69), "2026-12-04")["hrv_last_night"] is None


def test_every_header_has_a_column():
    import bigquery_writer as w
    import garmin_stats_daily as g
    cols = {f.name for f in w._STATS_SCHEMA}
    assert all(w._CSV_TO_STATS_COLS[h] in cols for h in g.HEADERS)
