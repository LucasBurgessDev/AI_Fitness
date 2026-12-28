"""
I/O for the daily picture, Training and Races pages: runs the BigQuery reads, loads the
stores and hands plain rows to duathlon.py.

Synchronous like plan_progress.py — call through asyncio.to_thread from routes, or
directly from agent.py's plain-def tools.
"""
from __future__ import annotations

import logging
import os
from datetime import date, datetime, time, timedelta
from typing import Any, Optional
from uuid import uuid4

import arrange
import duathlon as du
import injuries
import injury_trends
import race_ready
import season_store

LOGGER = logging.getLogger(__name__)
PROJECT_ID = os.environ.get("PROJECT_ID", "health-data-482722")
FULL_DAY_KCAL = 1200
BY_MEAL = "[by meal]"  # in calorie_entries.notes: the total is a sum of meals so far, see food_log.py
COMMUTE_MIN = 30  # ASSUMPTION: each way, about 10 km


def now_local() -> datetime:
    """Cloud Run runs in UTC; for an hour after midnight in summer that's yesterday."""
    try:
        from zoneinfo import ZoneInfo
        return datetime.now(ZoneInfo("Europe/London"))
    except Exception:
        return datetime.now()


def today_local() -> date:
    return now_local().date()


_bq: list = []  # one connection, kept: opening it takes longer than most cached answers


def _query(sql: str) -> list[dict]:
    import bq_cache
    from google.cloud import bigquery
    if not _bq:
        _bq.append(bigquery.Client(project=PROJECT_ID))
    client = _bq[0]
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
    today waits until the evening, unless a whole day's total was typed in."""
    now = now_local()
    finished = now.date() if now.hour >= 20 else now.date() - timedelta(days=1)
    g = f"{PROJECT_ID}.garmin"
    return f"""(
        SELECT date, COALESCE(e.calories_eaten, f.calories) AS calories_eaten, e.sugar_g,
               COALESCE(e.protein_g, IF(e.calories_eaten IS NULL, f.protein_g, NULL)) AS protein_g, e.notes,
               e.calories_eaten IS NULL AND f.calories IS NOT NULL AS from_garmin,
               (e.calories_eaten IS NOT NULL AND IFNULL(e.notes, '') != '{BY_MEAL}')
                 OR (COALESCE(e.calories_eaten, f.calories, 0) >= {FULL_DAY_KCAL} AND date <= '{finished}') AS logged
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


def _food_drift(today: date) -> int:
    """See duathlon.food_drift. 0 if there isn't enough to go on."""
    since = (today - timedelta(days=du.DRIFT_DAYS)).isoformat()
    try:
        return du.food_drift(load_stats(du.DRIFT_DAYS), _query(f"SELECT date, calories_eaten FROM {food_days()} WHERE date >= '{since}' AND logged"), today)
    except Exception as exc:
        LOGGER.warning("Food check against weight skipped: %s", exc)
        return 0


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


def _runs(acts: list[dict]) -> set[str]:
    return {str(a["date"])[:10] for a in acts if du.sport(a["activity_type"]) == "run"}


def _life(season: dict, acts: list[dict], today: date) -> dict[str, Any]:
    """What they've told us about their weeks. The usual commuting days are a setting."""
    import profile as profile_store
    kept = season.get("week") or {}
    return {"commute_days": profile_store.load().get("commute_days") or [], "days": kept.get("days") or {}, "set": kept.get("set") or {}, "rehab": kept.get("rehab") or [],
            **injuries.for_plan(season.get("injuries") or [], _runs(acts), today)}


def _body_log(season: dict, today: date) -> dict:
    """The daily body checks with tracked injuries carried through."""
    return injuries.carried(season["body_log"], season.get("injuries") or [], today)


def _outlook() -> tuple[dict, bool]:
    """The riding forecast, and whether there's a trainer to fall back on."""
    import profile as profile_store
    import weather
    p = profile_store.load()
    loc = p.get("location") or {}
    off = lambda d: d.weekday() >= 5 or d in arrange.bank_holidays(d.year)
    return weather.outlook(loc.get("lat"), loc.get("lon"), off, now_local()), arrange.has_trainer(p.get("equipment", ""))


def _week_inputs() -> dict[str, Any]:
    """Everything arrange.py needs, read once."""
    today = today_local()
    season = season_store.load()
    acts, stats = load_activities(56), load_stats()
    log = _body_log(season, today)
    return {"today": today, "log": log, "season": season, "acts": acts, "stats": stats, "plan": _plan().get("sessions") or [], "life": _life(season, acts, today),
            "ready": du.readiness(stats, log.get(today.isoformat()), log, today)}


def _day_extras(days: list[dict], life: dict, outlook: dict) -> list[dict]:
    """What's on around the training: dinners, and what the weather's doing."""
    for d in days:
        w, on = outlook.get(d["date"]), date.fromisoformat(d["date"])
        d["event"] = arrange.event(on, life)
        d["weather"] = {k: w[k] for k in ("state", "text", "icon", "low", "high")} if w else None
        for i in d["items"]:
            if i["state"] == "commute" and w and (w["to_work"] or w["home"]):
                when = "both ways" if w["to_work"] and w["home"] else "on the way in" if w["to_work"] else "on the way home"
                i["weather"] = f"{(w['to_work'] or w['home']).capitalize()} likely {when}."
    return days


def get_today() -> dict[str, Any]:
    from concurrent.futures import ThreadPoolExecutor
    today = today_local()
    iso = today.isoformat()
    with ThreadPoolExecutor(1) as pool:
        forecast = pool.submit(_outlook)
        x = _week_inputs()
        try:
            outlook, trainer = forecast.result()
        except Exception as exc:
            LOGGER.warning("Forecast skipped: %s", exc)
            outlook, trainer = {}, False
    races, log, life, ready = x["season"]["races"], x["log"], x["life"], x["ready"]
    mine = x["season"].get("injuries") or []
    did_rehab = [{"date": s["date"], "activity_type": "rehab", "title": s["title"], "duration_s": s["minutes"] * 60} for i in mine for s in i.get("rehab_done") or []]
    to_plan = arrange.monday_of(today) + timedelta(days=7 * (today.weekday() == 6))  # on a Sunday it's next week
    acts, stats, sessions = x["acts"], x["stats"], x["plan"]
    this, after = arrange.build(today, sessions, acts, races, ready["can_run"], life, outlook)
    phase = this["phase"]
    show = lambda rows: arrange.with_weather(rows, outlook, today, trainer)

    work = du.commute_ids(acts, life["commute_days"])
    done = [a for a in acts if str(a["date"])[:10] == iso]
    rode = [a for a in done if a.get("activity_id") in work]
    planned = show(du.adapt_sessions([s for s in sessions if s["date"] == iso and s["session_type"] != "rest"], ready))
    extras = show(du.adapt_sessions([s for s in this["suggestions"] if s["date"] == iso], ready))
    # Sessions already done keep counting towards the day's food, and so does cycling to work.
    as_done = lambda a: {"session_type": "commute" if a in rode else "done", "kind": du.sport(a["activity_type"]), "minutes": (a.get("duration_s") or 0) / 60, "kcal": a.get("calories")}
    fuel_sessions = planned + extras + [as_done(a) for a in (rode if planned else done)]
    if arrange.commutes(today, life) and len(rode) < 2 and (rode or now_local().hour < 12):
        fuel_sessions.append({"session_type": "commute", "kind": "ride", "minutes": COMMUTE_MIN * (2 - len(rode))})
    kind = du.day_type(today, fuel_sessions, races)
    race = du.next_race(today, races)
    kg = _weight_kg(stats)
    weight = du.weight_path(stats, _target_weight_kg(), today)
    on = arrange.event(today, life) or {}
    riding = {d.isoformat() for i in range(14) if arrange.commutes(d := today + timedelta(days=i), life)}
    monday = date.fromisoformat(after["monday"])
    upcoming = show([s for s in sessions if s["session_type"] != "rest" and s["date"] > iso and s.get("status") == "pending"])
    first = [s for s in upcoming if s["date"] == after["monday"]] + show([s for s in after["suggestions"] if s["date"] == after["monday"]])
    settled = [s for s in sessions if s["date"] <= iso or s.get("status") != "pending"]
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
        "week": {**this, "days": _day_extras(du.week_days(today, settled + upcoming, acts + did_rehab, show(this["suggestions"]), planned + extras, riding, work), life, outlook)},
        "next_week": {**after, "days": _day_extras(du.week_days(monday, upcoming, [], show(after["suggestions"]), first, riding, work), life, outlook)},
        "event": on or None,
        "forecast": [{"date": d, **{k: w[k] for k in ("state", "text", "icon", "low", "high")}} for d, w in sorted(outlook.items())],
        "commute_days": life["commute_days"],
        "fuel": du.fuel_target(kind, kg, stats, acts, fuel_sessions, phase, today, weight, on["label"] if on.get("kind") == "big_meal" else "", _food_drift(today)),
        "weight": weight,
        "basics": du.health_basics(stats, acts, _optional_rows("food", "protein_g"),
                                   _optional_rows("evening_checkin", "alcohol_drinks"), kg, today),
        "next_race": {**race, "days": (date.fromisoformat(race["date"]) - today).days,
                      "rating": race_ready.rate(race, races, acts, stats, log, today)} if race else None,
        "season_opens_in": max((du.season_window(today)[0] - today).days, 0),
        "body": x["season"]["body_log"].get(iso),
        "injuries": [injuries.summary(i, today, _runs(acts)) for i in injuries.active(mine)],
        "injuries_watched": [injuries.summary(i, today) for i in mine if injuries.watch(i, today)],
        "week_planned": to_plan.isoformat() in (x["season"].get("planned") or []),
        "body_areas": du.BODY_AREAS,
        "has_plan": bool(sessions),
    }


def app_sessions(days: int) -> tuple[list[dict], set[str]]:
    """The app's own sessions from today, as they'd be done: today's follow how they are
    today. Also the sports already done today. For garmin_send.py."""
    x = _week_inputs()
    today, iso = x["today"], x["today"].isoformat()
    outlook, _trainer = _outlook()
    weeks = arrange.build(today, x["plan"], x["acts"], x["season"]["races"], x["ready"]["can_run"], x["life"], outlook)
    mine = [s for w in weeks for s in w["suggestions"] if s["date"] <= (today + timedelta(days=days)).isoformat()]
    now = du.adapt_sessions([s for s in mine if s["date"] == iso], x["ready"])
    work = du.commute_ids(x["acts"], x["life"]["commute_days"])
    done = {du.sport(a["activity_type"]) for a in x["acts"] if str(a["date"])[:10] == iso and a.get("activity_id") not in work}
    return [s for s in now if s["kind"] not in done] + [s for s in mine if s["date"] > iso], done


def get_week_plan() -> dict[str, Any]:
    """Both weeks for the coach: every session as saved (before today's readiness or the
    weather changes how it's shown), with the ids needed to move it."""
    x = _week_inputs()
    today, life = x["today"], x["life"]
    outlook, trainer = _outlook()
    weeks = arrange.build(today, x["plan"], x["acts"], x["season"]["races"], x["ready"]["can_run"], life, outlook)
    todo = arrange.upcoming(today, x["plan"], weeks)
    on_today = {s.get("id"): s for s in du.adapt_sessions([s for s in todo if s["date"] == today.isoformat()], x["ready"])}
    shown = {s["id"]: s for s in arrange.with_weather(todo, outlook, today, trainer)}
    work = du.commute_ids(x["acts"], life["commute_days"])
    races = {r["date"]: r["name"] for r in x["season"]["races"]}
    days = []
    for i in range((date.fromisoformat(weeks[-1]["monday"]) - today).days + 7):
        d = today + timedelta(days=i)
        iso, w = d.isoformat(), outlook.get(d.isoformat())
        row: dict[str, Any] = {"date": iso, "day": f"{d:%A}", "week": "this" if iso < weeks[1]["monday"] else "next"}
        row["sessions"] = [{"id": s["id"], "title": s["title"], "sport": arrange.kind_of(s), "minutes": arrange.mins_of(s) or None,
                            "from": "app" if "kind" in s else "Garmin", **({"big": True} if arrange.is_big(s) else {}),
                            **({"held_back_today": x["ready"]["headline"]} if iso == today.isoformat() and s["id"] not in on_today else {}),
                            **({"why": s["note"]} if s.get("was") and s.get("note") else {}),
                            **({"weather_note": shown[s["id"]]["note"]} if shown[s["id"]].get("weather") else {})} for s in todo if s["date"] == iso]
        row |= {k: v for k, v in {"cycling_to_work": arrange.commutes(d, life), "event": arrange.event(d, life), "race": races.get(iso),
                                  "bank_holiday": d in arrange.bank_holidays(d.year),
                                  "riding_weather": f"{w['state']}: {w['text']}, {w['low']:.0f} to {w['high']:.0f}°" if w and w["low"] is not None else None}.items() if v}
        days.append(row)
    monday = arrange.monday_of(today).isoformat()
    return {"today": today.isoformat(), "readiness": {k: x["ready"][k] for k in ("verdict", "headline", "can_run")},
            "done_this_week": [{"date": str(a["date"])[:10], "title": a["title"], "sport": du.sport(a["activity_type"]), "minutes": round((a.get("duration_s") or 0) / 60),
                                **({"commute": True} if a.get("activity_id") in work else {})} for a in x["acts"] if str(a["date"])[:10] >= monday],
            "injuries": [{k: s[k] for k in ("name", "pain", "rated_days_ago", "stage_label", "effect")} for i in injuries.active(x["season"].get("injuries") or [])
                         for s in [injuries.summary(i, today, _runs(x["acts"]))]],
            "longest_safe_run_min": arrange.run_cap(x["acts"], today), "indoor_trainer": trainer,
            "usual_commute_days": [["Monday", "Tuesday", "Wednesday", "Thursday", "Friday"][i] for i in life["commute_days"] if i < 5],
            "weeks_they_arranged": [w["monday"] for w in weeks if w["arranged"]], "days": days}


def propose_week(changes: list[dict]) -> dict[str, Any]:
    x = _week_inputs()
    outlook, _trainer = _outlook()
    was = arrange.upcoming(x["today"], x["plan"], arrange.build(x["today"], x["plan"], x["acts"], x["season"]["races"], x["ready"]["can_run"], x["life"], outlook))
    return {**arrange.propose(x["today"], x["plan"], x["acts"], x["season"]["races"], x["ready"]["can_run"], x["life"], changes, outlook),
            "base": arrange.fingerprint(was, x["life"]), "plan_was": x["plan"]}


def fit_event(title: str, kind: str, day: str, minutes: int, session_id: str = "", taken: set[str] = frozenset()) -> Optional[dict[str, Any]]:
    """A training session about to go in the calendar, as the plan has or would have it:
    {session, changes}. The changes put it in the plan first, so the two always agree.
    None when it's further off than the plan goes. Raises ValueError if it isn't safe.
    taken: sessions that already have an event, besides the ones noted in the store."""
    x = _week_inputs()
    if date.fromisoformat(day) > arrange.monday_of(x["today"]) + timedelta(days=13):
        return None
    outlook, _trainer = _outlook()
    todo = arrange.upcoming(x["today"], x["plan"], arrange.build(x["today"], x["plan"], x["acts"], x["season"]["races"], x["ready"]["can_run"], x["life"], outlook))
    s = next((s for s in todo if session_id and s["id"] == session_id), None) or next((s for s in todo if s["date"] == day and arrange.kind_of(s) == kind), None)
    if not s and kind == "strength":
        # It counts as one of the week's, so the nearest one the app placed makes way for it.
        used = taken | {e.get("session") for e in ((x["season"].get("calendar") or {}).get("events") or {}).values()}
        week, core = arrange.monday_of(date.fromisoformat(day)), bool(arrange.CORE.search(title))
        s = min((s for s in todo if s["id"].startswith("app-") and arrange.kind_of(s) == "strength" and s["id"] not in used
                 and arrange.monday_of(du._d(s["date"])) == week and (not core or str(s.get("focus")).startswith("core"))),
                key=lambda s: abs((du._d(s["date"]) - date.fromisoformat(day)).days), default=None)
    resize = {"minutes": minutes} if s and abs(arrange.mins_of(s) - minutes) >= 10 else {}
    if s and s["date"] == day and not resize:
        return {"session": s, "changes": []}
    change = {"action": "add", "sport": kind, "date": day, "minutes": minutes, "title": title} if not s else \
        {"action": "move" if s["date"] != day else "change", "session_id": s["id"], "date": day, **resize}
    before = {t["id"] for t in todo}
    after = propose_week([change])
    after, warnings = after["sessions"], after["warnings"]
    got = next((t for t in after if (t["id"] == s["id"] if s else t["id"] not in before and t["date"] == day)), None)
    if not got:
        raise ValueError("The injury they're tracking rules that out for now.")
    return {"session": got, "changes": [change], "warnings": warnings}


def put_in_plan(title: str, kind: str, day: str, minutes: int, session_id: str = "", taken: set[str] = frozenset()) -> Optional[dict]:
    """Make sure the plan has this session, and return it as the plan has it."""
    fit = fit_event(title, kind, day, minutes, session_id, taken)
    if fit and fit["changes"]:
        save_week(fit["changes"])
    return fit and fit["session"]


def save_week(changes: list[dict], base: str = "") -> None:
    """Make the changes, but only to the week they were offered for, when `base` says which."""
    import plan_store
    plan_store.invalidate_cache()
    season_store.invalidate_cache()
    new = propose_week(changes)
    if base and new["base"] != base:
        raise ValueError("Your week has changed since this was offered. Ask your coach again.")
    old_plan = plan_store.load() if new["plan"] != new["plan_was"] else None
    if old_plan:
        plan_store.save({**old_plan, "sessions": new["plan"]})
    # Telling the coach about next week on a Sunday is planning it, as much as using the page.
    monday = (arrange.monday_of(today_local()) + timedelta(days=7)).isoformat()
    planned = today_local().weekday() == 6 and any(c.get("action") in ("commute", "no_commute", "event") and str(c.get("date")) >= monday for c in changes)

    def mutate(data: dict) -> None:
        data["week"] = {k: new["life"][k] for k in ("days", "set", "rehab")}
        if planned:
            _note_planned(data, monday)
    try:
        season_store.update(mutate)
    except Exception:
        if old_plan:  # both or neither
            plan_store.save(old_plan)
        raise


def _note_planned(data: dict, monday: str) -> None:
    data["planned"] = [*(m for m in data.get("planned") or [] if m != monday), monday][-8:]


def get_week_setup(which: str, changes: list[dict]) -> dict[str, Any]:
    """One week for the planning page: what's on each day and the training that fits
    around it, as it would be with `changes`. Saves nothing."""
    x = _week_inputs()
    today, plan, acts, races = x["today"], x["plan"], x["acts"], x["season"]["races"]
    can_run = x["ready"]["can_run"]
    outlook, trainer = _outlook()
    was = arrange.build(today, plan, acts, races, can_run, x["life"], outlook)
    base = arrange.fingerprint(arrange.upcoming(today, plan, was), x["life"])
    new = arrange.propose(today, plan, acts, races, can_run, x["life"], changes, outlook) if changes else {
        "life": x["life"], "weeks": was, "sessions": arrange.upcoming(today, plan, was), "warnings": []}
    week, life = new["weeks"][which == "next"], new["life"]
    monday = date.fromisoformat(week["monday"])
    shown = arrange.with_weather(new["sessions"], outlook, today, trainer)
    days = []
    for d in (monday + timedelta(days=i) for i in range(7)):
        if d < today:
            continue
        iso, w = d.isoformat(), outlook.get(d.isoformat())
        days.append({"date": iso, "commute": arrange.commutes(d, life), "event": arrange.event(d, life), "bank_holiday": d in arrange.bank_holidays(d.year),
                     "race": next((r["name"] for r in races if r["date"] == iso), None), "weather": {"icon": w["icon"], "text": w["text"], "state": w["state"]} if w else None,
                     "sessions": [{"title": s["title"], "sport": arrange.kind_of(s), "minutes": arrange.mins_of(s) or None, "note": s.get("note") or ""}
                                  for s in shown if s["date"] == iso]})
    return {"which": which, "monday": week["monday"], "end": (monday + timedelta(days=6)).isoformat(), "days": days, "base": base,
            "warnings": new["warnings"], "arranged": week["arranged"], "planned": week["monday"] in (x["season"].get("planned") or []), "events": arrange.EVENTS,
            "injuries": [injuries.summary(i, today, _runs(acts)) for i in injuries.active(x["season"].get("injuries") or [])]}


def save_week_setup(which: str, changes: list[dict], base: str) -> None:
    if changes:
        save_week(changes, base or "none")
    monday = arrange.monday_of(today_local()) + timedelta(days=7 * (which == "next"))
    season_store.update(lambda data: _note_planned(data, monday.isoformat()))


def get_injuries(said: str = "") -> dict[str, Any]:
    """The whole record, and the patterns in it. said: what the tap that asked for it did."""
    today, season = today_local(), season_store.load()
    items = season.get("injuries") or []
    try:
        acts = load_activities(injury_trends.YEAR + 40) if items else []
    except Exception as exc:
        LOGGER.warning("Injuries without activities: %s", exc)
        acts = []
    rows = [{**injuries.summary(i, today, _runs(acts)), **({} if i.get("healed") else _for_injury(i, season, today))} for i in items]
    no = injuries.avoid(items)
    monday, races = arrange.monday_of(today), {r["date"] for r in season["races"]}
    return {"today": today.isoformat(), "said": said, "strength": [k for k, out in (("core", "core"), ("legs", "strength")) if out not in no],
            "days": [{"date": d.isoformat(), "off": d < today or d.isoformat() in races} for d in (monday + timedelta(days=n) for n in range(14))], "areas": du.BODY_AREAS, "trends": injury_trends.find(items, acts, season["body_log"], today), "active": sorted((r for r in rows if not r["healed"]), key=lambda r: -r["pain"]),
            "healed": sorted((r for r in rows if r["healed"]), key=lambda r: r["healed"], reverse=True)}


def _for_injury(i: dict, season: dict, today: date) -> dict[str, Any]:
    """The sessions planned for one injury, and what there is to plan with."""
    week, iso, no = season.get("week") or {}, today.isoformat(), injuries.avoid(season.get("injuries") or [])
    noted = {e.get("session") for e in ((season.get("calendar") or {}).get("events") or {}).values()}
    lifts = [safe for items in (week.get("set") or {}).values() for s in items if s.get("injury") == i["id"] and s["kind"] == "strength" and (safe := du.safe_strength(arrange._asked(s), no))]
    todo = [s for s in week.get("rehab") or [] if s["injury"] == i["id"]] + [{**s, "injury": i["id"]} for s in lifts]
    keep = ("id", "date", "kind", "title", "minutes", "how")
    return {"choices": injuries.choices(i), "calm": injuries.ready_for_ideas(i),
            "sessions": [{**{k: s[k] for k in keep}, "at": s.get("at") or "", "in_calendar": s["id"] in noted} for s in sorted(todo, key=lambda s: (s["date"], s.get("at") or "")) if s["date"] >= iso],
            "did": [{k: s[k] for k in keep} for s in i.get("rehab_done") or [] if s["date"] == iso],
            "did_week": sum((today - du._d(s["date"])).days < 7 for s in i.get("rehab_done") or [])}


def _open_injury(data: dict, iid: Any) -> dict:
    i = next((i for i in data.get("injuries") or [] if i["id"] == iid and not i.get("healed")), None)
    if not i:
        raise ValueError("That injury isn't being tracked any more. Reload and try again.")
    return i


def plan_for_injury(email: str, a: dict[str, Any]) -> str:
    """Put rehab or strength in the plan from the Injuries page, and in their calendar if
    they want. Returns what happened, to show them."""
    today, kind = today_local(), a.get("kind")
    last = arrange.monday_of(today) + timedelta(days=13)
    days = sorted({date.fromisoformat(str(d)).isoformat() for d in a.get("days") or []})
    at, minutes = time.fromisoformat(str(a.get("at"))).strftime("%H:%M"), int(a.get("minutes") or 0)
    if not days:
        raise ValueError("Pick at least one day.")
    if days[0] < today.isoformat() or days[-1] > last.isoformat():
        raise ValueError(f"Pick days between today and {last:%A %-d %B}.")
    if not 5 <= minutes <= 90:
        raise ValueError("Between 5 and 90 minutes, please.")
    season_store.invalidate_cache()
    season = season_store.load()
    i = _open_injury(season, a.get("id"))
    if kind == "rehab":
        if {r["date"] for r in season["races"]} & set(days):
            raise ValueError("One of those is race day. Pick another.")
        made = injuries.rehab(i, days, [*(a.get("exercises") or []), *str(a.get("own") or "").splitlines()], minutes, at)

        def mutate(data: dict) -> None:
            _open_injury(data, i["id"])
            week = data.setdefault("week", {})
            have = week.get("rehab") or []
            twice = next((s["date"] for s in have if s["injury"] == i["id"] and s["date"] in days), None)
            if twice:
                raise ValueError(f"There's already rehab for this on {du._d(twice):%A %-d %B}. Remove that one first, or pick another day.")
            week["rehab"] = sorted([s for s in have if s["date"] >= today.isoformat()] + made, key=lambda s: s["date"])
        season_store.update(mutate)
    elif kind in ("core", "legs"):
        if ("strength" if kind == "legs" else "core") in injuries.avoid(season["injuries"]):
            raise ValueError(f"{'Leg' if kind == 'legs' else 'Core'} strength is out for now because of an injury.")
        x = _week_inputs()
        busy = {s["date"]: s for w in arrange.build(today, x["plan"], x["acts"], season["races"], x["ready"]["can_run"], x["life"], _outlook()[0]) for s in w["suggestions"] if s["kind"] == "strength"}
        clash = next((busy[d] for d in days if d in busy), None)
        if clash:
            raise ValueError(f"{clash['title']} is already in your plan on {du._d(clash['date']):%A %-d %B}. Pick another day.")
        ids = {f"you-{d}-strength-{uuid4().hex[:8]}": d for d in days}
        changes = [{"action": "add", "sport": "core" if kind == "core" else "strength", "date": d, "minutes": minutes, "id": sid, "injury": i["id"], "at": at} for sid, d in ids.items()]
        made = [{**s, "at": at} for s in propose_week(changes)["sessions"] if s["id"] in ids]
        save_week(changes)
    else:
        raise ValueError("Pick rehab or strength.")
    n = f"{len(made)} session{'s' if len(made) != 1 else ''}"
    if not a.get("calendar"):
        return f"{n} added to your plan."
    import calendar_sync
    why = calendar_sync.add(email, made)
    return f"{n} added to your plan and calendar." if not why else f"{n} added to your plan, but not all of it reached your calendar: {why}"


def act_on_session(email: str, do: str, a: dict[str, Any]) -> str:
    """One tap on a session on an injury's card."""
    today, sid = today_local(), str(a.get("session") or "")
    season_store.invalidate_cache()
    season = season_store.load()
    if do in ("session_calendar", "session_remove"):
        s = next((s for s in _for_injury(_open_injury(season, a.get("id")), season, today)["sessions"] if s["id"] == sid), None)
        if not s:
            raise ValueError("That session isn't in your plan any more. Reload and try again.")
        if do == "session_calendar":
            import calendar_sync
            why = "" if s["in_calendar"] else calendar_sync.add(email, [{**s, "at": s["at"] or "18:00"}])
            if why:
                raise ValueError(f"Not added: {why}")
            return "Added to your calendar."
        save_week([{"action": "remove", "session_id": sid}])
        return "Taken out of your plan."

    def mutate(data: dict) -> None:
        i, week = _open_injury(data, a.get("id")), data.setdefault("week", {})
        if do == "session_done":
            s = next((s for s in week.get("rehab") or [] if s["id"] == sid), None)
            if not s:
                raise ValueError("That session isn't in your plan any more. Reload and try again.")
            week["rehab"].remove(s)
            injuries.did_rehab(i, s, today)
        else:
            s = next((s for s in i.get("rehab_done") or [] if s["id"] == sid), None)
            if not s:
                raise ValueError("That session has gone. Reload and try again.")
            i["rehab_done"].remove(s)
            back = {k: v for k, v in s.items() if k != "planned"} | {"date": max(s["planned"], today.isoformat())}
            week["rehab"] = sorted([*(week.get("rehab") or []), back], key=lambda s: s["date"])
    season_store.update(mutate)
    return "Done. Nice work." if do == "session_done" else "Back in your plan."


def _drop_rehab(data: dict) -> None:
    """An injury that's healed or gone doesn't need its rehab any more."""
    week, still = data.get("week") or {}, {i["id"] for i in injuries.active(data.get("injuries") or [])}
    if week.get("rehab"):
        week["rehab"] = [s for s in week["rehab"] if s["injury"] in still]


def act_on_injury(do: str, args: dict[str, Any]) -> dict[str, Any]:
    """One tap on an injury card."""
    today, out = today_local(), {}

    def mutate(data: dict) -> None:
        data["injuries"], out["injury"] = injuries.act(data.get("injuries") or [], do, args, today)
        _drop_rehab(data)
        entry = data["body_log"].get(today.isoformat())
        if entry and do in ("close", "remove"):
            entry["niggles"] = [n for n in entry.get("niggles") or [] if n["area"] != out["injury"]["area"]]
    season_store.update(mutate)
    return out["injury"]


def save_injury(change: dict[str, Any]) -> dict[str, Any]:
    """Make one update from the coach. Returns the injury and what's left out of training."""
    today, out = today_local(), {}

    def mutate(data: dict) -> None:
        data["injuries"], found, _ = injuries.change(data.get("injuries") or [], change, today)
        _drop_rehab(data)
        entry = data["body_log"].get(today.isoformat())
        if entry and (change.get("status") or "active") != "active":  # this morning's score is out of date too
            entry["niggles"] = [n for n in entry.get("niggles") or [] if n["area"] != found["area"]]
        out.update(injury=found, avoid=injuries.avoid(data["injuries"]))
    season_store.update(mutate)
    return out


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


def _agenda(email: str) -> Optional[list[dict]]:
    """Today's and tomorrow's runs and rides from their calendar, read afresh each time.
    None if it can't be read, which the kit card says."""
    import calendar_store
    import calendar_sync
    try:
        return calendar_sync.agenda(email)
    except calendar_store.NotConnected:
        LOGGER.info("Kit card: no calendar connected")
    except Exception as exc:
        LOGGER.warning("Kit card: calendar unavailable: %s", exc)
    return None


def _sky() -> dict[str, list[dict]]:
    import profile as profile_store
    import weather
    try:
        loc = profile_store.load().get("location") or {}
        return weather.by_hour(loc.get("lat"), loc.get("lon"))
    except Exception as exc:
        LOGGER.warning("Kit card: no forecast: %s", exc)
        return {}


def get_kit(email: str) -> dict[str, Any]:
    """The kit card alone, so it can be checked against the calendar whenever it's shown."""
    from concurrent.futures import ThreadPoolExecutor

    import insights
    import profile as profile_store
    with ThreadPoolExecutor(3) as pool:
        day, agenda, sky = pool.submit(get_today), pool.submit(_agenda, email), pool.submit(_sky)
        day, agenda, sky = day.result(), agenda.result(), sky.result()
    card = insights.kit_card(now_local(), day["week"]["days"] + day["next_week"]["days"], sky, agenda, profile_store.load().get("runs") or "")
    return {"date": day["date"], "card": card and card[1]}


def get_insights(email: str) -> dict[str, Any]:
    """Today's catch-up cards. The day itself is needed; anything else that can't be
    read just means one card fewer."""
    from concurrent.futures import ThreadPoolExecutor

    import insights
    import profile as profile_store
    since = (today_local() - timedelta(days=8)).isoformat()

    def spare(fn, fallback):
        try:
            return fn()
        except Exception as exc:
            LOGGER.warning("Catch-up card skipped: %s", exc)
            return fallback
    with ThreadPoolExecutor(6) as pool:
        agenda, sky = pool.submit(_agenda, email), pool.submit(_sky)
        hurt = pool.submit(spare, lambda: get_injuries()["trends"], [])
        day, food = pool.submit(get_today), pool.submit(spare, lambda: _query(f"SELECT date, calories_eaten, protein_g FROM {food_days()} WHERE date >= '{since}' AND logged"), [])
        habits, mind = pool.submit(spare, lambda: get_patterns()["habits"], []), pool.submit(spare, lambda: get_mind()["grateful"], [])
        day, food, habits, mind = day.result(), food.result(), habits.result(), mind.result()
        day["injury_trends"] = hurt.result()
    return {"date": day["date"], "cards": insights.build(now_local(), day, load_stats(), food, habits, mind, load_activities(56),
                                                   sky.result(), agenda.result(), profile_store.load().get("runs") or "")}


def get_season() -> dict[str, Any]:
    today = today_local()
    season = season_store.load()
    body_log = _body_log(season, today)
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
            item["rating"] = race_ready.rate(r, races, acts, stats, body_log, today)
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
        "avoid": injuries.avoid(season_store.load().get("injuries") or []),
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


def get_goal_weeks(monday: date) -> dict[str, Any]:
    """What the Goals circles need beyond the activity totals: see goals.py."""
    from concurrent.futures import ThreadPoolExecutor

    import achievements
    import goals
    days = max((today_local() - monday).days + 84, (today_local() - date.fromisoformat(achievements.WEIGHT_FROM)).days)
    since = (today_local() - timedelta(days=days)).isoformat()
    with ThreadPoolExecutor(3) as pool:
        acts, stats = pool.submit(load_activities, days), pool.submit(load_stats, days)
        food = pool.submit(_query, f"SELECT date FROM {food_days()} WHERE date >= '{since}' AND logged")
        acts, stats, food = acts.result(), stats.result(), food.result()
    return {"weeks": goals.weekly(monday, acts, stats, [r["date"] for r in food]), "start_kg": goals.start_weight(stats),
            "phase": du.phase_for(today_local(), season_store.load()["races"], du.season_window(today_local()))}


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
