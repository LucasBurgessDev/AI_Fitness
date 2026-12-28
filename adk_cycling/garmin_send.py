"""
Puts the app's own sessions on their Garmin, so they're on the watch and bike computer.
Garmin Coach sessions are there already and are never touched.

What was sent is kept in gs://{bucket}/cycling-coach/garmin_sent.json, and nothing that
isn't in that list is ever changed or removed. The login is the one the hourly pipeline
keeps fresh: it's only read here, and never renewed, so the two can't invalidate each other.

Garmin has no official way in for a personal app, so this can stop working without notice.
Every failure leaves the app's plan as it was and is shown in Settings.
"""
from __future__ import annotations

import hashlib
import io
import json
import logging
import os
import tarfile
import threading
import time
from datetime import date, datetime, timedelta
from typing import Any, Callable, Optional

import quality
import season_data

LOGGER = logging.getLogger(__name__)
DAYS_AHEAD = 7
EVERY_S, LOOK_EVERY_S, LEASE_S = 3600, 6 * 3600, 240
SPORT = {"run": (1, "running"), "ride": (2, "cycling"), "strength": (5, "strength_training")}
EMPTY = {"on": False, "sent": {}, "clash": {}, "asked": False, "busy_until": 0, "tried": 0, "looked": 0, "last": None, "error": ""}
_lock = threading.Lock()
_local: dict[str, Any] = {}  # only without a bucket


class Unavailable(Exception):
    """Something to tell them: Garmin can't be reached right now."""


# ── What to send ─────────────────────────────────────────────────────────────

def parts(session: dict) -> list[dict]:
    """One app session as what gets recorded: a brick is a ride and then a run. Rehab
    is ticked off in the app, so it doesn't go on the watch."""
    if session["kind"] == "rehab":
        return []
    s = {k: session[k] for k in ("id", "date", "title", "kind", "minutes")} | {"how": session.get("how") or "", "work": session.get("work")}
    if s["kind"] != "brick":
        return [s]
    if s["title"] == "Run off the bike":
        return [{**s, "kind": "run"}]
    return [{**s, "id": f"{s['id']}.ride", "kind": "ride", "title": "Brick, part 1: ride", "minutes": max(s["minutes"] - 15, 15), "how": "Shoes ready by the door. Straight into the run."},
            {**s, "id": f"{s['id']}.run", "kind": "run", "title": "Brick, part 2: run", "minutes": 15, "work": None,
             "how": "First 8 minutes at race effort, then easy." if session.get("race_run") else "Easy. It will feel odd. That's the point."}]


def _step(order: int, kind: tuple[int, str], end: tuple[int, str], value: float, text: str = "", heart: Optional[tuple[int, int]] = None, **more: Any) -> dict:
    target = (4, "heart.rate.zone") if heart else (1, "no.target")
    return {"type": "ExecutableStepDTO", "stepOrder": order, "stepType": {"stepTypeId": kind[0], "stepTypeKey": kind[1], "displayOrder": kind[0]},
            "endCondition": {"conditionTypeId": end[0], "conditionTypeKey": end[1], "displayOrder": end[0], "displayable": True}, "endConditionValue": float(value),
            "targetType": {"workoutTargetTypeId": target[0], "workoutTargetTypeKey": target[1], "displayOrder": target[0]},
            **({"targetValueOne": float(heart[0]), "targetValueTwo": float(heart[1])} if heart else {}), **({"description": text[:200]} if text else {}), **more}


WARM, COOL, MAIN, EASE, REST, TIME, REPS = (1, "warmup"), (2, "cooldown"), (3, "interval"), (4, "recovery"), (5, "rest"), (2, "time"), (10, "reps")
# The routines on the Strength page, by duathlon.ROUTINES. Reps are both legs together.
_LEGS = [("LUNGE", REPS, 16, "Split squats, 8 each leg"), ("DEADLIFT", REPS, 16, "Single-leg deadlifts, 8 each leg, no weight"),
         ("CALF_RAISE", REPS, 15, "Calf raises, slow")]
_PLANK, _BUGS = ("PLANK", TIME, 60, "Side plank, 30 seconds each side"), ("HIP_STABILITY", REPS, 16, "Dead bugs, 8 each side")
ROUTINES = {
    "legs": [*_LEGS, _PLANK], "legs_only": _LEGS,
    "core": [_BUGS, ("HIP_STABILITY", REPS, 16, "Bird dogs, 8 each side"), _PLANK, ("PUSH_UP", REPS, 10, "Press-ups, from your knees if you like")],
    "core_only": [_BUGS, ("CRUNCH", REPS, 12, "Slow crunches"), ("SHOULDER_PRESS", REPS, 12, "Overhead press, sitting down")],
}


def _repeat(order: int, times: int, steps: list[dict], **more: Any) -> dict:
    return {"type": "RepeatGroupDTO", "stepOrder": order, "stepType": {"stepTypeId": 6, "stepTypeKey": "repeat", "displayOrder": 6}, "numberOfIterations": times, "smartRepeat": False,
            "endCondition": {"conditionTypeId": 7, "conditionTypeKey": "iterations", "displayOrder": 7, "displayable": False}, "endConditionValue": float(times), "workoutSteps": steps, **more}


def workout(s: dict, heart: Optional[dict[str, tuple[int, int]]]) -> dict:
    """In Garmin's format. `heart` is the heart-rate range for each effort."""
    heart = heart or {}
    sport_id, key = SPORT[s["kind"]]
    sport = {"sportTypeId": sport_id, "sportTypeKey": key, "displayOrder": sport_id}
    m = s["minutes"]
    if s["kind"] == "strength":
        steps = [_step(i + 2, MAIN, end, n, text, category=cat, exerciseName="") for i, (cat, end, n, text) in enumerate(ROUTINES[s.get("focus") or "legs"])]
        steps.append(_step(len(steps) + 2, REST, TIME, 60, "Breathe"))
        steps = [_repeat(1, 3, steps)]
    elif s.get("work"):
        w = s["work"]
        spare = m - quality.block(w)
        cool = max(5, round(spare / 3))
        # Heart rate takes minutes to catch up, so short efforts go by feel.
        target = heart.get(w["effort"]) if w["secs"] >= 300 else None
        steps = [_step(1, WARM, TIME, (spare - cool) * 60, "Build up gently"),
                 _repeat(2, w["reps"], [_step(3, MAIN, TIME, w["secs"], quality.EFFORT[w["effort"]].capitalize(), target), _step(4, EASE, TIME, w["rest"], "Easy")], skipLastRestStep=True),
                 _step(5, COOL, TIME, cool * 60, "Slow right down")]
    else:
        warm, cool = (5, 5) if s["kind"] == "run" else (10, 5)
        if m < warm + cool + 10 or s["id"].endswith(".run"):  # too short to split, or already warm
            warm = cool = 0
        rows = [(WARM, warm, "Walk, then jog" if s["kind"] == "run" else "Light pedalling"), (MAIN, m - warm - cool, s["how"]), (COOL, cool, "Slow right down")]
        steps = [_step(i + 1, kind, TIME, mins * 60, text, heart.get("easy") if kind is MAIN else None) for i, (kind, mins, text) in enumerate(r for r in rows if r[1])]
    return {"workoutName": s["title"][:80], "description": (s["how"] + " From your Health Coach app.").strip()[:500], "sportType": sport, "estimatedDurationInSecs": m * 60,
            "workoutSegments": [{"segmentOrder": 1, "sportType": sport, "workoutSteps": steps}]}


def fingerprint(s: dict) -> str:
    return hashlib.sha256(json.dumps(workout(s, None), sort_keys=True).encode()).hexdigest()[:16]


def steps_needed(want: list[dict], sent: dict[str, dict], today: str, done: set[str]) -> tuple[list[str], list[dict]]:
    """Ids to take off Garmin, and sessions to put on. A session that's moved or changed is
    both. One they've just done is left where it is, so Garmin can tick it off."""
    by_id = {s["id"]: s for s in want}
    drop = []
    for sid, was in sent.items():
        s = by_id.get(sid)
        if s and s["date"] == was["date"] and fingerprint(s) == was["print"]:
            continue
        if not s and was["date"] == today and was["kind"] in done:
            continue
        drop.append(sid)
    return drop, [s for s in want if s["id"] not in sent or s["id"] in drop]


# ── What's been sent ─────────────────────────────────────────────────────────

def _blob():
    import session_store
    _, bucket = session_store._get_client()
    return bucket and bucket.blob("cycling-coach/garmin_sent.json")


def _read() -> tuple[dict[str, Any], int, Any]:
    """Raises if it can't be read: forgetting what was sent would send it all again."""
    blob = _blob()
    if blob is None:
        return json.loads(json.dumps({**EMPTY, **_local})), 0, None
    from google.cloud.exceptions import NotFound
    try:
        return {**EMPTY, **json.loads(blob.download_as_text())}, blob.generation, blob
    except NotFound:
        return json.loads(json.dumps(EMPTY)), 0, blob


def update(mutate: Callable[[dict[str, Any]], Any]) -> dict[str, Any]:
    """Dev and live share this, so a write only lands on the version it was made from."""
    from google.api_core.exceptions import PreconditionFailed
    with _lock:
        for attempt in range(5):
            data, version, blob = _read()
            if mutate(data) is False:
                return data
            if blob is None:
                _local.clear()
                _local.update(data)
                return data
            try:
                blob.upload_from_string(json.dumps(data, ensure_ascii=False), content_type="application/json", if_generation_match=version)
                return data
            except PreconditionFailed:
                if attempt == 4:
                    raise
                time.sleep(0.2 * (attempt + 1))
    raise RuntimeError("unreachable")


def status() -> dict[str, Any]:
    d = _read()[0]
    today = season_data.today_local().isoformat()
    return {"on": d["on"], "count": sum(1 for s in d["sent"].values() if s["date"] >= today and not s.get("gone")), "last": d["last"], "error": d["error"],
            "clash": sorted((c for c in d["clash"].values() if c["date"] >= today), key=lambda c: c["date"]), "waiting": d["asked"]}


def switch(on: bool) -> dict[str, Any]:
    update(lambda d: d.update(on=on, asked=True, error="", tried=0))
    return status()


def ask() -> None:
    """The week has changed: send it at the next chance rather than within the hour."""
    try:
        update(lambda d: d.update(asked=True) if d["on"] and not d["asked"] else False)
    except Exception as exc:
        LOGGER.warning("Garmin will catch up within the hour: %s", exc)


# ── Garmin ───────────────────────────────────────────────────────────────────

def _connect():
    """With the pipeline's saved login. Never signs in and never renews."""
    from garminconnect import Garmin
    import session_store
    _, bucket = session_store._get_client()
    if bucket is None:
        raise Unavailable("Garmin isn't set up here.")
    try:
        with tarfile.open(fileobj=io.BytesIO(bucket.blob("garmin/token_cache.tar.gz").download_as_bytes())) as tar:
            login = next(tar.extractfile(m).read().decode() for m in tar.getmembers() if m.name.endswith("garmin_tokens.json"))
        g = Garmin()
        g.client.loads(login)
    except Exception as exc:
        raise Unavailable("Couldn't use your Garmin login.") from exc
    if g.client._token_expires_soon():
        raise Unavailable("Waiting for the hourly Garmin update to renew the login.")

    def no_renewing(*_a: Any, **_k: Any) -> None:
        raise Unavailable("Garmin turned down the saved login.")
    g.client._refresh_session = no_renewing
    return g


def _hearts(g: Any) -> dict[str, tuple[int, int]]:
    """Heart-rate ranges by effort. Easy goes up to the top of zone 3, about 80% of maximum: where you can still talk. Zone 2
    alone would have the watch complaining through every run for someone new to it."""
    try:
        z = next(z for z in g.connectapi("/biometric-service/heartRateZones") if z.get("sport") == "DEFAULT")
        z1, z3, z4, z5 = (int(z[f"zone{n}Floor"]) for n in (1, 3, 4, 5))
        return {"easy": (z1, z4 - 1), "steady": (z3, z4 + 4), "hard": (z4, z5)} if 60 <= z1 < z3 < z4 < z5 <= 210 else {}
    except Exception as exc:
        LOGGER.warning("No heart rate zones, sending without a target: %s", exc)
        return {}


def _calendar(g: Any, first: date, last: date) -> list[dict]:
    out = []
    for y, m in sorted({(first.year, first.month), (last.year, last.month)}):
        out += [i for i in (g.get_scheduled_workouts(y, m) or {}).get("calendarItems") or [] if i.get("itemType") == "workout"]
    # A month's page includes days from its neighbours.
    return list({i["id"]: i for i in out if first.isoformat() <= str(i.get("date"))[:10] <= last.isoformat()}.values())


def _take_off(g: Any, was: dict) -> None:
    from garminconnect import GarminConnectNotFoundError
    for call, key in ((g.unschedule_workout, "schedule"), (g.delete_workout, "workout")):
        try:
            if was.get(key):
                call(was[key])
        except GarminConnectNotFoundError:
            pass  # already gone


def sync() -> dict[str, Any]:
    """Make Garmin match the app. One copy of the app at a time, and what's been done is
    saved after every step, so stopping halfway never sends anything twice."""
    if os.environ.get("K_SERVICE", "").endswith("-dev"):
        # Dev shares the live app's storage. Two versions planning different weeks would keep
        # undoing each other on the watch, so only the live one sends. This asks it to.
        return update(lambda d: d.update(asked=True))
    now = time.time()
    mine = False

    def start(d: dict) -> Any:
        nonlocal mine
        mine = d["busy_until"] < now
        return d.update(busy_until=now + LEASE_S, tried=now, asked=False) if mine else False
    state = update(start)
    if not mine:
        return state
    error = ""
    try:
        today = season_data.today_local()
        iso, last = today.isoformat(), today + timedelta(days=DAYS_AHEAD)
        want, done = [], set()
        if state["on"]:
            sessions, done = season_data.app_sessions(DAYS_AHEAD)
            want = [p for s in sessions for p in parts(s)]
        drop, add = steps_needed(want, state["sent"], iso, done)
        # Off clears what's ahead. Garmin is only asked when there's something to do, or now
        # and then to notice what's changed over there.
        if drop or add or (state["on"] and now - state["looked"] > LOOK_EVERY_S):
            g = _connect()
            for sid in drop:
                _take_off(g, state["sent"][sid])
                state = update(lambda d, sid=sid: d["sent"].pop(sid, None) and None)
            items = _calendar(g, today, last)
            seen, ours = {i["id"] for i in items}, {s["schedule"] for s in state["sent"].values()}
            theirs = [i for i in items if i["id"] not in ours]
            heart = _hearts(g) if add else {}
            clash = {}
            for s in add:
                same = [i for i in theirs if str(i["date"])[:10] == s["date"] and i.get("sportTypeKey") == SPORT[s["kind"]][1]]
                left = next((i for i in same if i.get("title") == s["title"]), None)  # sent, but we stopped before noting it
                if same and not left:
                    clash[s["id"]] = {"date": s["date"], "title": s["title"], "theirs": same[0].get("title") or "a workout"}
                    continue
                if left:
                    row = {"workout": left.get("workoutId"), "schedule": left["id"]}
                else:
                    made = g.upload_workout(workout(s, heart))
                    row = {"workout": made["workoutId"], "schedule": g.schedule_workout(made["workoutId"], s["date"])["workoutScheduleId"]}
                row |= {"date": s["date"], "kind": s["kind"], "title": s["title"], "print": fingerprint(s)}
                state = update(lambda d, s=s, row=row: d["sent"].update({s["id"]: row}))
                seen.add(row["schedule"])

            def looked(d: dict) -> None:
                d.update(clash=clash, looked=now)
                for row in d["sent"].values():  # deleted on Garmin: they didn't want it, so don't put it back
                    row["gone"] = row["date"] >= iso and row["schedule"] not in seen
            update(looked)
    except Unavailable as exc:
        error = str(exc)
    except Exception as exc:
        LOGGER.exception("Sending to Garmin failed: %s", exc)
        error = "That didn't reach Garmin. It will try again within the hour."
    return update(lambda d: d.update(busy_until=0, error=error, **({} if error else {"last": datetime.fromtimestamp(now).astimezone().isoformat(timespec="seconds")})))


def tick() -> None:
    """Called every five minutes."""
    if os.environ.get("K_SERVICE", "").endswith("-dev"):
        return
    d, now = _read()[0], time.time()
    if d["busy_until"] > now or not (d["on"] or d["sent"]):
        return
    if (d["asked"] and not d["error"]) or now - d["tried"] >= EVERY_S:
        sync()
