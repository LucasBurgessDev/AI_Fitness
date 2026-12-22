import os
import sys
from datetime import date, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "adk_cycling"))
import achievements as ac  # noqa: E402
import season_store  # noqa: E402

TODAY = date(2027, 1, 20)


def ago(n):
    return (TODAY - timedelta(days=n)).isoformat()


def act(kind, day, km=5.0, start="08:00", mins=30):
    return {"activity_id": f"{kind}{day}{start}", "activity_type": kind, "date": day, "title": kind,
            "start_time_local": f"{day} {start}:00", "distance_m": km * 1000, "duration_s": mins * 60}


def build(acts=(), stats=(), checkins=(), food=(), weeks=(), races=(), target=82):
    c = ac.collection(list(acts), list(stats), list(checkins), list(food), list(weeks), list(races), target, TODAY)
    return c, {f["key"]: f for f in c["families"]}


def dates(fam):
    return {t["tier"]: t["date"] for t in fam["tiers"] if t["date"]}


def test_streak_is_not_broken_by_an_unfinished_today():
    assert ac.streak([ago(3), ago(2), ago(1)], TODAY)["current"] == 3
    assert ac.streak([ago(4), ago(3), ago(2)], TODAY)["current"] == 0


def test_old_record_survives_a_newer_shorter_streak():
    s = ac.streak([ago(n) for n in range(50, 65)] + [ago(1), ago(0)], TODAY)
    assert (s["current"], s["best"]) == (2, 15)
    assert s["reached"][3] == ago(62)


def test_longest_run_earns_every_tier_it_passes():
    _, f = build([act("running", ago(20), 3.2), act("running", ago(5), 8.4)])
    assert dates(f["longest_run"]) == {3: ago(20), 5: ago(5), 8: ago(5)}
    assert f["longest_run"]["next"] == 10 and f["longest_run"]["pct"] == 84


def test_totals_and_bricks():
    _, f = build([act("road_biking", ago(3), 20, "10:00", 60), act("running", ago(3), 5, "11:05")])
    assert dates(f["bricks"]) == {1: ago(3)}
    assert f["ride_total"]["value"] == 20 and f["ride_total"]["next"] == 500


def test_weight_needs_more_than_one_light_morning():
    kg = lambda n, v: {"date": ago(n), "weight_lbs": v * 2.20462}
    rows = [kg(n, 90) for n in range(30, 23, -1)] + [kg(10, 90), kg(9, 90), kg(8, 87.5)]
    c, f = build(stats=rows)
    assert not dates(f["weight"]) and f["weight"]["next"] == 88
    assert f["weight"]["tiers"][-1]["tier"] == 82
    _, f = build(stats=rows + [kg(n, 87.8) for n in range(1, 4)])
    assert 88 in dates(f["weight"])


def test_no_weight_ladder_without_enough_weigh_ins_or_already_at_goal():
    assert "weight" not in build()[1]
    assert "weight" not in build(stats=[{"date": ago(n), "weight_lbs": 80 * 2.20462} for n in range(5)])[1]


def test_weekly_goal_recorded_twice_counts_once():
    _, f = build(weeks=[("weekly_steps", "2027-01-12"), ("weekly_steps", "2027-01-12"), ("weekly_steps", "2027-01-19")])
    assert f["goals"]["value"] == 2


def test_race_needs_recordings_not_just_a_past_date():
    r = {"id": "r", "name": "R", "date": ago(4)}
    assert build(races=[r])[1]["races"]["value"] == 0
    legs = [act("running", ago(4), 5, "09:00", 25), act("road_biking", ago(4), 20, "09:27", 40), act("running", ago(4), 2.5, "10:09", 14)]
    assert build(legs, races=[r])[1]["races"]["value"] == 1


def test_claim_is_silent_first_then_once_each(monkeypatch):
    monkeypatch.setattr(season_store, "_GCS_BUCKET", "")
    monkeypatch.setattr(season_store, "_cache", None)
    a, b = {"id": "a"}, {"id": "b"}
    assert season_store.claim("announced", [a], ["z"]) == []
    assert season_store.claim("announced", [a, b, {"id": "z"}], []) == [b]
    assert season_store.claim("announced", [a, b], []) == []


def test_update_retries_when_the_other_app_wrote_first(monkeypatch):
    from google.api_core.exceptions import PreconditionFailed
    import json
    live = {"data": {"races": [], "body_log": {}, "announced": []}, "gen": 1}

    class Blob:
        generation = None

        def download_as_text(self):
            self.generation = live["gen"]
            return json.dumps(live["data"])

        def upload_from_string(self, text, content_type, if_generation_match):
            if live["gen"] == 1:  # the other app gets in between our read and write
                live.update(data={"races": [], "body_log": {}, "announced": ["a"]}, gen=2)
            if if_generation_match != live["gen"]:
                raise PreconditionFailed("stale")
            live.update(data=json.loads(text), gen=live["gen"] + 1)

    monkeypatch.setattr(season_store, "_GCS_BUCKET", "b")
    monkeypatch.setattr(season_store, "_blob", Blob)
    monkeypatch.setattr(season_store, "_cache", None)
    monkeypatch.setattr(season_store.time, "sleep", lambda s: None)
    assert season_store.claim("announced", [{"id": "a"}], []) == []
    assert live["data"]["announced"] == ["a"]
