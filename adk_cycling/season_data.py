"""
I/O for the daily picture, Training and Races pages: runs the BigQuery reads, loads the
stores and hands plain rows to duathlon.py.

Synchronous like plan_progress.py — call through asyncio.to_thread from routes, or
directly from agent.py's plain-def tools.
"""
from __future__ import annotations

import logging
import os
from datetime import date, datetime, timedelta
from typing import Any

import duathlon as du
import race_ready
import season_store

LOGGER = logging.getLogger(__name__)
PROJECT_ID = os.environ.get("PROJECT_ID", "health-data-482722")
FULL_DAY_KCAL = 1200


def now_local() -> datetime:
    """Cloud Run runs in UTC; for an hour after midnight in summer that's yesterday."""
    try:
        from zoneinfo import ZoneInfo
        return datetime.now(ZoneInfo("Europe/London"))
    except Exception:
        return datetime.now()


def today_local() -> date:
    return now_local().date()


def _query(sql: str) -> list[dict]:
    import bq_cache
    from google.cloud import bigquery
    client = bigquery.Client(project=PROJECT_ID)
    for _ in range(5):
        try:
            return bq_cache.query(client, sql)
        except Exception as exc:
            patched = bq_cache.patch_missing_column(sql, exc)
            if not patched:
                raise
            sql = patched
    return bq_cache.query(client, sql)


def load_activities(days: int = 84) -> list[dict]:
    since = (today_local() - timedelta(days=days)).isoformat()
    rows = _query(f"""
        SELECT activity_id, date, start_time_local, title, activity_type, distance_m, duration_s,
               calories, avg_hr, max_hr, elevation_gain_m, running_cadence_spm,
               hr_zone_1_secs, hr_zone_2_secs, hr_zone_3_secs, hr_zone_4_secs, hr_zone_5_secs
        FROM `{PROJECT_ID}.garmin.garmin_activities`
        WHERE date >= '{since}'
        QUALIFY ROW_NUMBER() OVER (PARTITION BY activity_id ORDER BY run_date DESC) = 1
    """)
    return du.drop_double_recordings(rows)


def load_stats(days: int = 35) -> list[dict]:
    since = (today_local() - timedelta(days=days)).isoformat()
    return _query(f"""
        SELECT date, sleep_score, sleep_total_hr, hrv_avg, hrv_last_night, rhr, body_battery, body_battery_high, avg_stress,
               race_5k_secs, race_10k_secs, cals_total, cals_active, weight_lbs, steps, step_goal
        FROM `{PROJECT_ID}.garmin.garmin_stats`
        WHERE date >= '{since}'
        QUALIFY ROW_NUMBER() OVER (PARTITION BY date ORDER BY run_date DESC, timestamp DESC) = 1
        ORDER BY date DESC
    """)


def food_days() -> str:
    """One row per day of food, as SQL. What was typed in here wins; otherwise what
    MyFitnessPal passed to Garmin. `logged` is whether the day looks finished: a day
    that only has breakfast in it so far, or was filled in ahead, shouldn't count. So
    today's import waits until the evening."""
    now = now_local()
    finished = now.date() if now.hour >= 20 else now.date() - timedelta(days=1)
    g = f"{PROJECT_ID}.garmin"
    return f"""(
        SELECT date, COALESCE(e.calories_eaten, f.calories) AS calories_eaten, e.sugar_g,
               COALESCE(e.protein_g, IF(e.calories_eaten IS NULL, f.protein_g, NULL)) AS protein_g, e.notes,
               e.calories_eaten IS NULL AND f.calories IS NOT NULL AS from_garmin,
               e.calories_eaten IS NOT NULL OR (IFNULL(f.calories, 0) >= {FULL_DAY_KCAL} AND date <= '{finished}') AS logged
        FROM `{g}.calorie_entries` e FULL JOIN `{g}.garmin_food` f USING (date))"""


def save_food(day: str, values: dict[str, Any], add: bool = False) -> None:
    """One row per day. add puts a meal on top of the day's total, summed in the database
    so a stale page can't overwrite it; otherwise only the columns given are replaced."""
    from google.cloud import bigquery
    amounts = ("calories_eaten", "sugar_g", "protein_g")
    if add:
        sets = [f"{c} = IF(S.{c} IS NULL, T.{c}, IFNULL(T.{c}, 0) + S.{c})" for c in amounts]
    else:
        sets = [f"{c} = S.{c}" for c in (*amounts, "notes") if c in values]
    sql = f"""
    MERGE `{PROJECT_ID}.garmin.calorie_entries` T
    USING (SELECT @date AS date, @calories_eaten AS calories_eaten, @sugar_g AS sugar_g, @protein_g AS protein_g,
                  @notes AS notes, CURRENT_TIMESTAMP() AS updated_at) S
    ON T.date = S.date
    WHEN MATCHED THEN UPDATE SET {", ".join(sets + ["updated_at = S.updated_at"])}
    WHEN NOT MATCHED THEN INSERT (date, calories_eaten, sugar_g, protein_g, notes, updated_at)
      VALUES (S.date, S.calories_eaten, S.sugar_g, S.protein_g, S.notes, S.updated_at)
    """
    number = lambda c, cast: cast(values[c]) if values.get(c) is not None else None
    bigquery.Client(project=PROJECT_ID).query(sql, job_config=bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("date", "STRING", day),
        bigquery.ScalarQueryParameter("calories_eaten", "INT64", number("calories_eaten", int)),
        bigquery.ScalarQueryParameter("sugar_g", "FLOAT64", number("sugar_g", float)),
        bigquery.ScalarQueryParameter("protein_g", "FLOAT64", number("protein_g", float)),
        bigquery.ScalarQueryParameter("notes", "STRING", values.get("notes") or ""),
    ])).result()
    import bq_cache
    bq_cache.clear()


def _plan() -> dict:
    """The Garmin (or custom) plan with statuses as last computed. Never fatal: these
    pages are still useful without a plan."""
    try:
        import plan_progress
        import plan_store
        plan_progress.ensure_garmin_plan_synced()
        plan = plan_store.load()
        return plan if plan.get("active") else {}
    except Exception as exc:
        LOGGER.warning("Plan unavailable for season pages: %s", exc)
        return {}


def _optional_rows(table: str, column: str) -> list[dict]:
    """Self-logged data. The table may not exist yet, and one missing card
    shouldn't take the whole page down."""
    since = (today_local() - timedelta(days=8)).isoformat()
    try:
        if table == "food":
            return _query(f"SELECT date, {column} FROM {food_days()} WHERE date >= '{since}' AND logged")
        return _query(f"""
            SELECT date, {column} FROM `{PROJECT_ID}.garmin.{table}` WHERE date >= '{since}'
            QUALIFY ROW_NUMBER() OVER (PARTITION BY date ORDER BY submitted_at DESC) = 1
        """)
    except Exception as exc:
        LOGGER.warning("%s unavailable: %s", table, exc)
        return []


def _target_weight_kg() -> float:
    """The weight goal from Settings, so it lives in one place."""
    import profile as profile_store
    kpi = (profile_store.load().get("kpis") or {}).get("target_weight_kg") or {}
    return float(kpi.get("target") or profile_store.DEFAULTS["kpis"]["target_weight_kg"]["target"])


def _weight_kg(stats: list[dict]) -> float:
    for r in stats:
        if r.get("weight_lbs"):
            return float(r["weight_lbs"]) / 2.20462
    import profile as profile_store
    return float(profile_store.load().get("weight_kg") or 80)


def get_today() -> dict[str, Any]:
    today = today_local()
    iso = today.isoformat()
    season = season_store.load()
    races, log = season["races"], season["body_log"]
    acts, stats, plan = load_activities(56), load_stats(), _plan()
    window = du.season_window(today)
    phase = du.phase_for(today, races, window)
    ready = du.readiness(stats, log.get(iso), log, today)
    week = du.fill_week(today, phase, plan.get("sessions") or [], acts, races, ready["can_run"])
    long = race_ready.this_week(acts, races, today)
    taken = {s["date"] for s in plan.get("sessions") or [] if s["session_type"] != "rest" and s.get("status") == "pending"}
    if phase != "recover":
        week["suggestions"] = race_ready.stretch(week["suggestions"], long, today, taken | du.rest_days_chosen(plan.get("sessions") or []) | {r["date"] for r in races})

    planned = [s for s in plan.get("sessions") or [] if s["date"] == iso and s["session_type"] != "rest"]
    extras = [s for s in week["suggestions"] if s["date"] == iso]
    done = [a for a in acts if str(a["date"])[:10] == iso]
    planned = du.adapt_sessions(planned, ready)
    extras = du.adapt_sessions(extras, ready)
    # Sessions already done keep counting towards the day's food.
    fuel_sessions = planned + extras + (
        [{"session_type": "done", "kind": du.sport(a["activity_type"]), "minutes": (a.get("duration_s") or 0) / 60,
          "kcal": a.get("calories")}
         for a in done] if not planned else [])
    kind = du.day_type(today, fuel_sessions, races)
    race = du.next_race(today, races)
    kg = _weight_kg(stats)
    weight = du.weight_path(stats, _target_weight_kg(), today)
    return {
        "date": iso,
        "phase": {"key": phase, **du.PHASES[phase]},
        "readiness": ready,
        "sessions": [{**{k: s.get(k) for k in ("title", "description", "target_duration_min", "note", "status")},
                      "sport": s.get("kind") or du.session_sport(s)} for s in planned],
        "extras": extras,
        "done": [{"title": a["title"], "sport": du.sport(a["activity_type"]),
                  "km": round((a.get("distance_m") or 0) / 1000, 1),
                  "minutes": round((a.get("duration_s") or 0) / 60)} for a in done],
        "week": {**week, "days": du.week_days(today, plan.get("sessions") or [], acts, week["suggestions"],
                                              planned + extras)},
        "fuel": du.fuel_target(kind, kg, stats, acts, fuel_sessions, phase, today, weight),
        "weight": weight,
        "basics": du.health_basics(stats, acts, _optional_rows("food", "protein_g"),
                                   _optional_rows("evening_checkin", "alcohol_drinks"), kg, today),
        "next_race": {**race, "days": (date.fromisoformat(race["date"]) - today).days,
                      "rating": race_ready.rate(race, races, acts, stats, log, today)} if race else None,
        "season_opens_in": max((window[0] - today).days, 0),
        "body": log.get(iso),
        "body_areas": du.BODY_AREAS,
        "has_plan": bool(plan),
    }


def _logged(today: date) -> dict[str, bool]:
    """What's been filled in. Not cached: right after you save something, the card asking
    for it has to go, whichever copy of the app answers."""
    from google.cloud import bigquery
    g, iso, before = f"{PROJECT_ID}.garmin", today.isoformat(), (today - timedelta(days=1)).isoformat()
    row = next(iter(bigquery.Client(project=PROJECT_ID).query(f"""
        SELECT
          EXISTS(SELECT 1 FROM `{g}.morning_checkin` WHERE date = '{iso}' AND source = 'app') AS morning,
          EXISTS(SELECT 1 FROM `{g}.evening_checkin` WHERE date = '{iso}' AND source = 'app') AS evening,
          EXISTS(SELECT 1 FROM {food_days()} WHERE date = '{iso}' AND logged) AS food_today,
          EXISTS(SELECT 1 FROM {food_days()} WHERE date = '{before}' AND logged) AS food_yesterday
    """).result()))
    return dict(row.items())


def _skin_due(email: str, reminders: dict) -> int:
    if not reminders.get("skin_check_enabled"):
        return 0
    try:
        import skin_bq
        return skin_bq.count_lesions_needing_check(PROJECT_ID, email, reminders.get("skin_check_frequency_days", 30))
    except Exception as exc:
        LOGGER.warning("Skin check count unavailable: %s", exc)
        return 0


def get_next(email: str) -> dict[str, Any]:
    """Today, plus the most important thing to do right now."""
    from concurrent.futures import ThreadPoolExecutor

    import next_up
    import profile as profile_store

    now = now_local()
    reminders = profile_store.load().get("reminders") or {}
    with ThreadPoolExecutor(3) as pool:
        day, log, skin = pool.submit(get_today), pool.submit(_logged, now.date()), pool.submit(_skin_due, email, reminders)
        day, log, skin = day.result(), log.result(), skin.result()
    # get_today has just read these, so they come from the cache.
    return {**day, "log": log, "next_up": next_up.next_up(now, day, log, load_stats(), load_activities(56),
                                              reminders.get("evening_checkin_time"), skin,
                                              reminders.get("morning_checkin_time") if reminders.get("morning_checkin_enabled") else None)}


def get_season() -> dict[str, Any]:
    today = today_local()
    season = season_store.load()
    races = sorted(season["races"], key=lambda r: r["date"])
    acts, stats = load_activities(84), load_stats()
    window = du.season_window(today)
    run_ref = du.run_reference(stats, [a for a in acts if du.sport(a["activity_type"]) == "run"])
    bike_ref = du.bike_reference([a for a in acts if du.sport(a["activity_type"]) == "ride"])
    phase = du.phase_for(today, races, window)

    out = []
    for r in races:
        rd = date.fromisoformat(r["date"])
        item = {**r, "days": (rd - today).days, "legs": du.race_legs(r)}
        if rd >= today:
            item["estimate"] = du.estimate(r, run_ref, bike_ref)
            item["rating"] = race_ready.rate(r, races, acts, stats, season["body_log"], today)
            item["bricks"] = sum(1 for b in du.find_bricks(acts) if (today - du._d(b["date"])).days <= 56)
            item["plan"] = race_ready.day_plan(r, item["estimate"], _weight_kg(stats))
        if rd <= today:
            item["result"] = du.stitch_race([a for a in acts if str(a["date"])[:10] == r["date"]], item["legs"]) or r.get("result")
        out.append(item)
    return {
        "today": today.isoformat(), "window": [d.isoformat() for d in window],
        "phase": {"key": phase, **du.PHASES[phase]},
        "timeline": du.timeline(today, races, window),
        "long": race_ready.this_week(acts, races, today), "build_up": race_ready.build_up(acts, races, today),
        "races": out, "bricks": du.find_bricks(acts)[::-1][:8],
        "missing": [n for n, ref in (("a recent run of 3 km or more", run_ref),
                                     ("an outdoor ride of 15 km or more", bike_ref)) if not ref],
    }


def get_running() -> dict[str, Any]:
    today = today_local()
    acts, stats = load_activities(84), load_stats()
    runs = [a for a in acts if du.sport(a["activity_type"]) == "run"]
    monday = today - timedelta(days=today.weekday())
    weeks = [{"week": (monday - timedelta(days=7 * i)).isoformat(), "km": 0.0} for i in range(11, -1, -1)]
    index = {w["week"]: w for w in weeks}
    easy = hard = 0.0
    for a in runs:
        d = date.fromisoformat(str(a["date"])[:10])
        wk = index.get((d - timedelta(days=d.weekday())).isoformat())
        if wk:
            wk["km"] = round(wk["km"] + (a.get("distance_m") or 0) / 1000, 1)
        if (today - d).days < 28:
            z = [a.get(f"hr_zone_{i}_secs") or 0 for i in range(1, 6)]
            easy += sum(z[:2])
            hard += sum(z[2:])
    ref = du.run_reference(stats, runs)
    return {
        "guard": du.run_guard(acts, today),
        "weeks": weeks,
        "easy_pct": round(100 * easy / (easy + hard)) if easy + hard else None,
        "predictions": [{"label": n, "secs": round(du.riegel(ref["km"], ref["secs"], km))}
                        for n, km in (("5K", 5), ("10K", 10), ("Half", 21.1))] if ref else [],
        "prediction_source": ref["source"] if ref else None,
        "runs": [{"date": str(a["date"])[:10], "title": a["title"], "km": round((a.get("distance_m") or 0) / 1000, 2),
                  "secs": a.get("duration_s"), "pace_s": du.pace_s_per_km(a), "hr": a.get("avg_hr"),
                  "cadence": a.get("running_cadence_spm")} for a in reversed(runs)],
    }


def _weekly(acts: list[dict], today: date, value) -> list[dict]:
    """Twelve Monday-start weeks, oldest first, with value(activity) summed."""
    monday = today - timedelta(days=today.weekday())
    weeks = [{"week": (monday - timedelta(days=7 * i)).isoformat(), "n": 0} for i in range(11, -1, -1)]
    index = {w["week"]: w for w in weeks}
    for a in acts:
        d = date.fromisoformat(str(a["date"])[:10])
        wk = index.get((d - timedelta(days=d.weekday())).isoformat())
        if wk:
            wk["n"] += value(a)
    return weeks


def get_strength() -> dict[str, Any]:
    today = today_local()
    acts = [a for a in load_activities(84) if du.sport(a["activity_type"]) == "strength"]
    phase = du.phase_for(today, season_store.load()["races"], du.season_window(today))
    weeks = _weekly(acts, today, lambda a: 1)
    last = max((str(a["date"])[:10] for a in acts), default=None)
    return {
        "target": du.PHASES[phase]["targets"]["strength"],
        "phase": du.PHASES[phase]["label"],
        "weeks": weeks,
        "this_week": weeks[-1]["n"],
        "days_since": (today - date.fromisoformat(last)).days if last else None,
        "sessions": [{"date": str(a["date"])[:10], "title": a["title"],
                      "minutes": round((a.get("duration_s") or 0) / 60)} for a in reversed(acts)][:12],
    }


def get_mind() -> dict[str, Any]:
    """The written side of the check-ins, newest first."""
    since = (today_local() - timedelta(days=60)).isoformat()

    def rows(table: str, columns: str) -> list[dict]:
        return _query(f"""
            SELECT date, {columns} FROM `{PROJECT_ID}.garmin.{table}` WHERE date >= '{since}'
            QUALIFY ROW_NUMBER() OVER (PARTITION BY date ORDER BY submitted_at DESC) = 1
            ORDER BY date DESC
        """)

    evening, morning = rows("evening_checkin", "gratitude, notes"), rows("morning_checkin", "notes, priority")
    notes = [{"date": str(r["date"])[:10], "when": when, "text": r["notes"].strip()}
             for when, rs in (("Evening", evening), ("Morning", morning)) for r in rs if (r.get("notes") or "").strip()]
    return {
        "grateful": [{"date": str(r["date"])[:10], "text": r["gratitude"].strip()}
                     for r in evening if (r.get("gratitude") or "").strip()][:20],
        "notes": sorted(notes, key=lambda n: n["date"], reverse=True)[:20],
    }


def _checkins(table: str, columns: str, since: str) -> list[dict]:
    return _query(f"""
        SELECT date, {columns} FROM `{PROJECT_ID}.garmin.{table}` WHERE date >= '{since}'
        QUALIFY ROW_NUMBER() OVER (PARTITION BY date ORDER BY submitted_at DESC) = 1
    """)


def get_review(week: str = "") -> dict[str, Any]:
    """The week in review. `week` is any day in the week wanted; default is the latest."""
    from concurrent.futures import ThreadPoolExecutor

    import review
    today, latest = today_local(), review.week_of(today_local())
    monday = latest
    if week:
        d = date.fromisoformat(week)
        monday = min(max(d - timedelta(days=d.weekday()), latest - timedelta(weeks=26)), latest)
    days = (today - monday).days + 35
    since = (today - timedelta(days=days)).isoformat()
    with ThreadPoolExecutor(5) as pool:
        jobs = {
            "acts": pool.submit(load_activities, days), "stats": pool.submit(load_stats, days),
            "food": pool.submit(_query, f"SELECT date, calories_eaten, protein_g FROM {food_days()} WHERE date >= '{since}' AND logged"),
            "mornings": pool.submit(_checkins, "morning_checkin", "mood_score", since),
            "evenings": pool.submit(_checkins, "evening_checkin", "mood_score, alcohol_drinks", since),
        }
        data = {k: j.result() for k, j in jobs.items()}
    r = review.build(monday, today, _target_weight_kg(), **data)
    return {**r, "older": (monday - timedelta(days=7)).isoformat() if monday > latest - timedelta(weeks=26) else None,
            "newer": (monday + timedelta(days=7)).isoformat() if monday < latest else None}


def get_patterns() -> dict[str, Any]:
    from concurrent.futures import ThreadPoolExecutor

    import patterns
    since = (today_local() - timedelta(days=365)).isoformat()
    with ThreadPoolExecutor(4) as pool:
        jobs = [pool.submit(_checkins, "evening_checkin", "alcohol_drinks, worked_late, chocolate", since),
                pool.submit(load_stats, 365), pool.submit(_checkins, "morning_checkin", "mood_score", since),
                pool.submit(load_activities, 365)]
        return patterns.find(*(j.result() for j in jobs))


def get_achievements() -> dict[str, Any]:
    """Every achievement, from the whole history."""
    from concurrent.futures import ThreadPoolExecutor

    import achievements

    def rows(sql: str) -> list[dict]:
        try:
            return _query(sql)
        except Exception as exc:  # self-logged tables may not exist yet
            LOGGER.warning("Achievements query skipped: %s", exc)
            return []

    g = f"{PROJECT_ID}.garmin"
    with ThreadPoolExecutor(5) as pool:
        acts = pool.submit(load_activities, 3650)
        stats = pool.submit(_query, f"""
            SELECT date, steps, step_goal, sleep_total_hr, weight_lbs FROM `{g}.garmin_stats`
            QUALIFY ROW_NUMBER() OVER (PARTITION BY date ORDER BY run_date DESC, timestamp DESC) = 1""")
        checkins = pool.submit(rows, f"""
            SELECT date FROM `{g}.morning_checkin` UNION DISTINCT SELECT date FROM `{g}.evening_checkin`""")
        food = pool.submit(rows, f"SELECT date FROM {food_days()} WHERE logged")
        # The sync just after midnight on a Monday can still be finishing off last week.
        weeks = pool.submit(rows, f"""
            SELECT JSON_VALUE(context, '$.key') AS key, DATE(TIMESTAMP_SUB(timestamp, INTERVAL 3 HOUR)) AS date
            FROM `{g}.coaching_log`
            WHERE session_id = 'system-achievements' AND JSON_VALUE(context, '$.type') = 'kpi'""")
        return achievements.collection(
            acts.result(), stats.result(), [r["date"] for r in checkins.result()], [r["date"] for r in food.result()],
            [(r["key"], str(r["date"])) for r in weeks.result() if r["key"] in achievements.WEEKLY_GOALS],
            season_store.load()["races"], _target_weight_kg(), today_local())
