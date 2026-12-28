"""
Injuries, from the day they're reported until they've stayed away. Pure: the list lives in
season_store under "injuries", and today's date comes in as an argument. Patterns across
injuries are in injury_trends.py.

A pain score in the daily body check only counts for that day. An injury's latest score
stands until there's a newer one, so a sore knee nobody mentions on Tuesday is still a
sore knee on Tuesday.

The way through:
  settle   calm it down. Whatever hurts is left out of the plan; for a leg, strength is core only
  rebuild  leg strength comes back. Running still waits
  return   run-walks that get longer, a step at a time
  healed   then four weeks of watching, in case it comes back
One that never got bad enough to stop running goes from settle straight to healed. The app
says when it's time to move on; the user decides.

One injury: {id, area, side, what, started, opened, stage, stage_since, avoid: ["run", "ride"],
  readings: [{date, pain, note, run}], todos: [{id, text, every, on, done: [dates]}], physio: date seen or "",
  healed: date or "", checks: [dates it was still fine], flares: [dates it came back while being watched],
  closings: [{date, helped, cause}], rehab_done: [sessions they've ticked off, with the day in "date"]}
Only the fields up to 2026-12-25 are certain to be there: id, area, side, what, started, avoid, readings, healed.
`avoid` is what they've been told or decided to leave out, whatever the pain score says.
"""
from __future__ import annotations

import copy
from datetime import date, timedelta
from typing import Any, Optional
from uuid import uuid4

import duathlon as du

NO_RUN_PAIN = 4        # the same line duathlon.readiness draws
PHYSIO_AFTER_DAYS = 14
SIDES = ("", "left", "right", "both")
AVOID = {"run": ["run"], "ride": ["ride"], "both": ["run", "ride"], "none": []}


def active(items: list[dict]) -> list[dict]:
    return [i for i in items if not i.get("healed")]


def name(i: dict) -> str:
    if i["area"] == "other":
        return i.get("what") or "Sore spot"
    return f"{i['side']} {i['area']}".strip().capitalize() if i.get("side") != "both" else f"Both sides, {i['area']}"


def pain(i: dict) -> int:
    return i["readings"][-1]["pain"]


def low(i: dict) -> str:
    """The name in the middle of a sentence."""
    return name(i).lower() if i["area"] != "other" else name(i)


# ── Where it's got to ────────────────────────────────────────────────────────

STAGES = {"settle": "Calm it down", "rebuild": "Build strength", "return": "Back to running", "healed": "Healed"}
WATCH_DAYS = 28
WATCH_CHECKS = (7, 14, 28)
REBUILD_DAYS = 5  # ASSUMPTION: least time on strength before running on it again
# ASSUMPTION: an ordinary beginner's run-walk ladder. (title, minutes, how)
RUN_WALK = [
    ("Run-walk, 8 × 1 min", 24, "Run 1 minute, walk 2, eight times."),
    ("Run-walk, 5 × 3 min", 25, "Run 3 minutes, walk 2, five times."),
    ("Run-walk, 4 × 5 min", 24, "Run 5 minutes, walk 1, four times."),
    ("Short easy run", 20, "Twenty minutes without stopping, as slowly as you like."),
    ("Easy run", 30, "Half an hour, slow enough to chat."),
]
# Common gentle exercises, offered as ideas once it has settled.
EXERCISES = {
    "foot": ["Towel scrunches, 3 × 10", "Calf raises, 3 × 12"], "ankle": ["Stand on one leg, 3 × 30 sec", "Calf raises, 3 × 12"],
    "achilles": ["Slow calf raises, 3 × 12", "Seated calf raises, 3 × 15"], "calf": ["Slow calf raises, 3 × 12", "Bent-knee calf raises, 3 × 12"],
    "shin": ["Toe raises against a wall, 3 × 15", "Calf raises, 3 × 12"], "knee": ["Wall sit, 4 × 30 sec", "Slow step-downs, 3 × 8"],
    "hamstring": ["Bridge hold, 4 × 30 sec", "Hamstring slides, 3 × 8"], "quad": ["Wall sit, 4 × 30 sec", "Straight leg raises, 3 × 12"],
    "hip": ["Side-lying leg raises, 3 × 12", "Bridges, 3 × 12"], "glute": ["Bridges, 3 × 12", "Side-lying leg raises, 3 × 12"],
    "back": ["Cat-cow, 10 slow", "Bird dog, 3 × 8 each side"], "neck": ["Slow neck turns, 10 each way", "Shoulder blade squeezes, 3 × 10"],
    "shoulder": ["Wall slides, 3 × 10", "Shoulder blade squeezes, 3 × 10"],
}
EVERY = {"daily": 1, "alternate": 2, "weekly": 7, "once": 0}


def stage(i: dict) -> str:
    return "healed" if i.get("healed") else i.get("stage") or "settle"


def opened(i: dict) -> str:
    """When this bout of it was first logged."""
    return i.get("opened") or i["readings"][0]["date"]


def bout(i: dict) -> list[dict]:
    return [r for r in i["readings"] if r["date"] >= opened(i)]


def path(i: dict) -> list[str]:
    """The stages this one goes through. Being in one already keeps it on the list."""
    leg, worst = i["area"] in du.LOWER_LIMB, max((r["pain"] for r in bout(i)), default=0)
    stops_running = leg and worst >= NO_RUN_PAIN or "run" in (i.get("avoid") or []) or stage(i) == "return"
    serious = stops_running or worst >= NO_RUN_PAIN or stage(i) == "rebuild"
    return ["settle"] + ["rebuild"] * serious + ["return"] * stops_running + ["healed"]


def progress(i: dict, runs: set[str], today: date) -> dict[str, Any]:
    """How far up the run-walks they are. A step counts when that day's score and the next
    one after it are both 3 or below. A bad one goes back a step."""
    since = i.get("stage_since") or opened(i)
    ran = {d for d in runs if since <= d <= today.isoformat()} | {r["date"] for r in i["readings"] if r.get("run") and r["date"] >= since}
    n, waiting = 0, False
    for d in sorted(ran):
        on = next((r["pain"] for r in i["readings"] if r["date"] == d), 0)
        until = (du._d(d) + timedelta(days=3)).isoformat()
        after = next((r["pain"] for r in i["readings"] if d < r["date"] <= until), None)
        if on >= NO_RUN_PAIN or (after or 0) >= NO_RUN_PAIN:
            n = max(n - 1, 0)
        elif after is not None:
            n += 1
        elif today.isoformat() <= until:
            waiting = True
    n = min(n, len(RUN_WALK))
    title, minutes, how = RUN_WALK[min(n, len(RUN_WALK) - 1)]
    return {"done": n, "of": len(RUN_WALK), "waiting": waiting, "title": title, "minutes": minutes, "how": how}


def next_stage(i: dict, runs: set[str], today: date) -> Optional[dict[str, Any]]:
    """What comes next, and whether it's time."""
    if i.get("healed"):
        return None
    now, way, scores = stage(i), path(i), [r["pain"] for r in bout(i)]
    to = way[way.index(now) + 1]
    below = lambda most, n: {"text": f"{'0' if not most else f'{most} or below'} on your last {n} daily scores", "met": len(scores) >= n and max(scores[-n:]) <= most}
    needs = []
    if now == "rebuild":
        needs.append({"text": f"{REBUILD_DAYS} days of building strength", "met": (today - du._d(i.get("stage_since") or opened(i))).days >= REBUILD_DAYS})
    if now == "return":
        p = progress(i, runs, today)
        needs.append({"text": f"All {p['of']} run-walks done ({p['done']} so far)", "met": p["done"] >= p["of"]})
    needs.append(below(1, 3) if to == "healed" else below(3, 2) if now == "settle" else below(2, 3))
    return {"to": to, "label": STAGES[to], "needs": needs, "met": all(n["met"] for n in needs)}


def avoid(items: list[dict]) -> list[str]:
    """What to leave out of training for now. "strength" is leg work and "core" is core and
    arms, so a sore leg still leaves core sessions, see duathlon.safe_strength."""
    out: set[str] = set()
    for i in active(items):
        out |= set(i.get("avoid") or [])
        sore = i["area"] in du.LOWER_LIMB and pain(i) >= NO_RUN_PAIN
        if sore or "return" in path(i) and stage(i) != "return":
            out |= {"run", "strength"} if sore or stage(i) == "settle" else {"run"}
        if pain(i) >= NO_RUN_PAIN:
            out |= du.UPPER.get(i["area"], set())
    return sorted(out)


def for_plan(items: list[dict], runs: set[str], today: date) -> dict[str, Any]:
    """What the planner needs to know, see arrange.py: sports to leave out, whether rides
    should all be easy, and the run-walks still to do."""
    ladders = [RUN_WALK[min(progress(i, runs, today)["done"], len(RUN_WALK) - 1):] for i in active(items) if stage(i) == "return"]
    return {"avoid": avoid(items), "gentle": any(stage(i) == "settle" and "return" in path(i) or i["area"] in du.LOWER_LIMB and pain(i) >= NO_RUN_PAIN for i in active(items)),
            "run_walk": [list(s) for s in max(ladders, key=len, default=[])]}


def due(t: dict, today: date) -> bool:
    if t["every"] == "once":
        return not t["done"] and (not t.get("on") or t["on"] <= today.isoformat())
    return not t["done"] or (today - du._d(max(t["done"]))).days >= EVERY[t["every"]]


def watch(i: dict, today: date) -> Optional[dict[str, Any]]:
    """The four weeks after it healed."""
    if not i.get("healed") or (gone := (today - du._d(i["healed"])).days) > WATCH_DAYS + 3:
        return None
    checked = max(((du._d(c) - du._d(i["healed"])).days for c in i.get("checks") or []), default=0)
    passed = [n for n in WATCH_CHECKS if n <= gone]
    if checked >= WATCH_DAYS:
        return None
    return {"day": gone, "of": WATCH_DAYS, "due": bool(passed) and checked < passed[-1]}


def carried(body_log: dict[str, dict], items: list[dict], today: date, days: int = 14) -> dict[str, dict]:
    """The body log with each injury's score filled in on the days since it was first
    logged. The injury wins over that day's check-in for the same place, as it's newer."""
    out = dict(body_log)
    for back in range(days):
        iso = (today - timedelta(days=back)).isoformat()
        worst: dict[str, int] = {}
        for i in items:
            known = [r for r in i["readings"] if r["date"] <= iso]
            if known and not (i.get("healed") and i["healed"] <= iso):
                worst[i["area"]] = max(worst.get(i["area"], 0), known[-1]["pain"])
        if worst:
            entry = out.get(iso) or {"legs": None, "ill": False, "niggles": [], "note": ""}
            out[iso] = {**entry, "niggles": [n for n in entry.get("niggles") or [] if n["area"] not in worst]
                        + [{"area": a, "pain": p} for a, p in worst.items() if p]}
    leave_out, iso = avoid(items), today.isoformat()
    if leave_out:
        out[iso] = {**(out.get(iso) or {"legs": None, "ill": False, "niggles": [], "note": ""}), "avoid": leave_out}
    return out


# ── Sessions for it ──────────────────────────────────────────────────────────

def ready_for_ideas(i: dict) -> bool:
    """Common exercises are only suggested once it's calm. Their physio's are fine any time."""
    return pain(i) < NO_RUN_PAIN


def choices(i: dict) -> list[dict[str, Any]]:
    """Exercises to pick from: what's on its to-do list, then the common ones."""
    mine = [t["text"] for t in i.get("todos") or [] if t["every"] != "once"]
    return [{"text": t, "mine": t in mine} for t in dict.fromkeys(mine + (EXERCISES.get(i["area"], []) if ready_for_ideas(i) else []))]


def rehab(i: dict, days: list[str], exercises: list[str], minutes: int, at: str) -> list[dict]:
    """Rehab sessions, one a day, in the shape arrange.py keeps them."""
    todo = list(dict.fromkeys(t for e in exercises if (t := str(e).strip()[:80])))
    if not todo:
        raise ValueError("Pick or add at least one exercise.")
    if len(todo) > 10:
        raise ValueError("Ten exercises is the most for one session.")
    where = f"both {i['area']}s" if i.get("side") == "both" and i["area"] != "other" else low(i)
    return [{"id": f"you-{d}-rehab-{uuid4().hex[:8]}", "date": d, "kind": "rehab", "title": f"Rehab: {where}", "minutes": minutes, "at": at,
             "how": ". ".join(todo) + ". Stop if it hurts.", "exercises": todo, "injury": i["id"]} for d in days]


def did_rehab(i: dict, s: dict, today: date) -> None:
    """Tick off a session, and any of its exercises that are to-dos."""
    iso = today.isoformat()
    i["rehab_done"] = [*(i.get("rehab_done") or []), {**s, "planned": s["date"], "date": iso}][-60:]
    for t in i.get("todos") or []:
        if t["text"] in s["exercises"] and iso not in t["done"]:
            t["done"] = (t["done"] + [iso])[-120:]


def find(items: list[dict], area: str, side: str = "", what: str = "") -> Optional[dict]:
    """The active injury they mean, or None if it's a new one."""
    same = [i for i in active(items) if i["area"] == area and (not side or not i.get("side") or i["side"] == side)]
    if area == "other" and what:
        same = [i for i in same if (i.get("what") or "").lower() == what.lower()]
    if len(same) > 1:
        raise ValueError("There's more than one like that. Say which: " + ", ".join(name(i) for i in same) + ".")
    return same[0] if same else None


def read(i: dict, score: int, note: str, today: date, ran: bool = False) -> None:
    """Today's score, replacing an earlier one from today."""
    iso = today.isoformat()
    before = next((r for r in i["readings"] if r["date"] == iso), {})
    i["readings"] = [r for r in i["readings"] if r["date"] != iso] + [
        {"date": iso, "pain": score, "note": note or before.get("note", ""), **({"run": True} if ran or before.get("run") else {})}]


def reopen(i: dict, today: date) -> None:
    """It came back while it was being watched, so it's the same injury."""
    i["closings"] = i.get("closings") or [{"date": i["healed"], "helped": "", "cause": ""}]  # healed before these were kept
    i.update(healed="", stage="settle", stage_since=today.isoformat(), opened=today.isoformat(), checks=[], physio="", flares=[*(i.get("flares") or []), today.isoformat()])
    if today.isoformat() == i["readings"][-1]["date"]:
        i["readings"].pop()  # the 0 from closing it earlier today


def close(i: dict, today: date, helped: str = "", cause: str = "") -> None:
    i["healed"], i["checks"] = today.isoformat(), []
    i["closings"] = [*(i.get("closings") or []), {"date": today.isoformat(), "helped": helped.strip()[:300], "cause": cause.strip()[:300]}]


def change(items: list[dict], c: dict[str, Any], today: date) -> tuple[list[dict], dict, bool]:
    """Apply one update. Returns the new list, the injury, and whether it's a new one.
    Raises ValueError when it doesn't make sense."""
    items = copy.deepcopy(items)
    area, side, what = str(c.get("area") or "").lower().strip(), str(c.get("side") or "").lower().strip(), str(c.get("what") or "").strip()[:80]
    score, do, note = int(c.get("pain", -1)), c.get("status") or "active", str(c.get("note") or "").strip()[:300]
    if area not in du.BODY_AREAS:
        raise ValueError(f"area is one of: {', '.join(du.BODY_AREAS)}")
    if side not in SIDES:
        raise ValueError("side is left, right or both, or empty.")
    if not -1 <= score <= 10:
        raise ValueError("pain is 0 to 10.")
    if do not in ("active", "healed", "remove"):
        raise ValueError("status is active, healed or remove.")
    if c.get("avoid") and c["avoid"] not in AVOID:
        raise ValueError(f"avoid is one of: {', '.join(AVOID)}, or empty to leave it as it is.")
    found = find(items, area, side, what)
    if found is None and do == "active":  # back within the four weeks
        found = next((i for i in items if watch(i, today) and i["area"] == area and (not side or not i.get("side") or i["side"] == side)
                      and (area != "other" or (i.get("what") or "").lower() == what.lower())), None)
        if found and score > 0:
            reopen(found, today)
        else:
            found = None
    new = found is None
    if new:
        if do != "active":
            raise ValueError("There's no injury like that being tracked.")
        if score < 0:
            raise ValueError("Ask how bad the pain is out of 10 first.")
        found = {"id": uuid4().hex[:12], "area": area, "side": side, "what": what, "started": today.isoformat(), "opened": today.isoformat(), "stage": "settle", "stage_since": today.isoformat(),
                 "avoid": [], "readings": [], "todos": [], "healed": ""}
        items.append(found)
    if do == "remove":
        return [i for i in items if i is not found], found, False
    if c.get("started"):
        try:
            started = date.fromisoformat(str(c["started"]))
        except ValueError:
            raise ValueError("started needs to be YYYY-MM-DD.")
        if started > today:
            raise ValueError("It can't have started in the future.")
        found["started"] = started.isoformat()
    found["side"], found["what"] = side or found.get("side", ""), what or found.get("what", "")
    if c.get("avoid"):
        found["avoid"] = list(AVOID[c["avoid"]])
    if do == "healed":
        read(found, max(score, 0), note, today)
        close(found, today, str(c.get("helped") or ""), str(c.get("cause") or ""))
    elif score >= 0 or note:
        read(found, score if score >= 0 else pain(found), note, today)
    return items, found, new


def _todo(i: dict, tid: str) -> dict:
    t = next((t for t in i.get("todos") or [] if t["id"] == tid), None)
    if not t:
        raise ValueError("That to-do has gone. Reload and try again.")
    return t


def act(items: list[dict], do: str, a: dict[str, Any], today: date) -> tuple[list[dict], dict]:
    """One tap on an injury card, or one step the coach offered. Same rules as change()."""
    items, iso = copy.deepcopy(items), today.isoformat()
    i = next((i for i in items if i["id"] == a.get("id")), None)
    if i is None:
        raise ValueError("That injury isn't here any more. Reload and try again.")
    if i.get("healed") and do not in ("fine", "back", "remove", "edit"):
        raise ValueError("That one is marked as healed.")
    if do == "score":
        score = int(a.get("pain", -1))
        if not 0 <= score <= 10:
            raise ValueError("Pain is 0 to 10.")
        read(i, score, str(a.get("note") or "").strip()[:300], today, bool(a.get("run")))
    elif do == "unscore":
        if len(bout(i)) < 2 and a.get("date", "") >= opened(i):
            raise ValueError("It needs at least one score. Change it instead.")
        i["readings"] = [r for r in i["readings"] if r["date"] != a.get("date")]
    elif do == "edit":
        area, side = str(a.get("area") or i["area"]), str(a.get("side") or "")
        if area not in du.BODY_AREAS or side not in SIDES:
            raise ValueError("Pick where it is.")
        started = date.fromisoformat(str(a.get("started") or i["started"]))
        if started > today:
            raise ValueError("It can't have started in the future.")
        if a.get("avoid") and a["avoid"] not in AVOID:
            raise ValueError("Pick what to leave out.")
        i.update(area=area, side=side, what=str(a.get("what") or "").strip()[:80], started=started.isoformat())
        if a.get("avoid"):
            i["avoid"] = list(AVOID[a["avoid"]])
    elif do == "todo_add":
        text, every, on = str(a.get("text") or "").strip()[:80], a.get("every") or "daily", str(a.get("on") or "")
        if not text or every not in EVERY:
            raise ValueError(f"Say what to do, and how often: {', '.join(EVERY)}.")
        if on:
            date.fromisoformat(on)
        if len(i.get("todos") or []) >= 12:
            raise ValueError("That's plenty of to-dos. Remove one first.")
        i.setdefault("todos", []).append({"id": uuid4().hex[:8], "text": text, "every": every, "on": on, "done": []})
    elif do == "todo_tick":
        t = _todo(i, a.get("todo"))
        t["done"] = [d for d in t["done"] if d != iso] if iso in t["done"] else (t["done"] + [iso])[-120:]
    elif do == "todo_remove":
        i["todos"].remove(_todo(i, a.get("todo")))
    elif do == "physio":
        i["physio"] = iso
    elif do == "stage":
        to = a.get("to")
        if to not in path(i)[:-1]:
            raise ValueError("That stage isn't part of this one.")
        i.update(stage=to, stage_since=iso)
        if to == "return":
            i["avoid"] = [k for k in i.get("avoid") or [] if k != "run"]
    elif do == "close":
        close(i, today, str(a.get("helped") or ""), str(a.get("cause") or ""))
    elif do == "fine":
        i["checks"] = [*(i.get("checks") or []), iso]
    elif do == "back":
        score = int(a.get("pain", -1))
        if not i.get("healed") or not watch(i, today):
            raise ValueError("Log it as a new one.")
        if not 1 <= score <= 10:
            raise ValueError("Pain is 1 to 10.")
        reopen(i, today)
        read(i, score, str(a.get("note") or "").strip()[:300], today)
    elif do == "remove":
        items.remove(i)
    else:
        raise ValueError("That can't be done here.")
    return items, i


def effect(i: dict) -> str:
    """What this one injury is doing to the plan, in words."""
    told, score, way, now = i.get("avoid") or [], pain(i), path(i), stage(i)
    leg = i["area"] in du.LOWER_LIMB
    if score >= 6:
        return "No running or riding until this eases. Core work is fine if it doesn't hurt." if leg else "No training until this eases."
    if now == "return":
        return f"Running is paused until it's {NO_RUN_PAIN - 1} or below." if leg and score >= NO_RUN_PAIN else "Your runs are short run-walks for now, a step at a time."
    no_ride = "No riding in your plan until you say it's fine again."
    if "return" in way:
        runs = ("No running while it settles, and strength days are core only." if now == "settle" or leg and score >= NO_RUN_PAIN
                else "Strength is back in your plan. Running waits for the next stage.")
        return f"{runs} {no_ride if 'ride' in told else 'Easy riding only, if it is pain-free.' if now == 'settle' else ''}".strip()
    lift = {"back": "No strength work", "neck": "Strength days are legs only", "shoulder": "Strength days are legs only"}.get(i["area"])
    if lift and score >= NO_RUN_PAIN:
        return f"{lift} until it's {NO_RUN_PAIN - 1} or below. " + (no_ride if "ride" in told else "The rest of your plan carries on.")
    return no_ride if "ride" in told else "Your plan carries on as normal. Stop if it gets worse."


def _actions(i: dict, s: dict[str, Any], today: date) -> list[dict[str, str]]:
    """What there is to do about it today, most important first."""
    who, out = low(i), []
    if s["watch"]:
        return [{"kind": "check", "title": f"Is your {who} still fine?" if i["area"] != "other" else f"{who}: still fine?",
                 "why": f"It healed {s['watch']['day']} days ago. Catching it early makes it a small problem."}] if s["watch"]["due"] else []
    if s["rated_days_ago"]:
        ran = s["step"] and s["step"]["waiting"]
        last = "yesterday" if s["rated_days_ago"] == 1 else f"{s['rated_days_ago']} days ago"
        out.append({"kind": "score", "title": (f"How's your {who}?" if i["area"] != "other" else f"{who}: how is it now?"),
                    "why": ("You've run on it since, so this decides the next step." if ran else f"You put it at {s['pain']} out of 10 {last}. Your plan goes by that until you say otherwise.")})
    if s["back_off"]:
        out.append({"kind": "stage", "title": f"Give your {who} a rest", "why": "It's hurting more again. Going back to calming it down now saves time later."})
    elif s["next"] and s["next"]["met"]:
        out.append({"kind": "stage", "title": f"{name(i)}: ready to move on", "why": f"You've done what this stage needs. Next: {s['next']['label'].lower()}."
                    if s["next"]["to"] != "healed" else "It looks like it's no longer a problem. Mark it as healed when you agree."})
    out += [{"kind": "todo", "title": t["text"], "why": f"For your {who}." if i["area"] != "other" else f"For {who}."} for t in s["todos"] if t["due"]]
    if s["physio"]:
        out.append({"kind": "physio", "title": f"Get your {who} looked at" if i["area"] != "other" else f"Get {who} looked at", "why": "It's bad enough, or has gone on long enough, to be worth a physio's time."})
    return out


def summary(i: dict, today: date, runs: set[str] = frozenset()) -> dict[str, Any]:
    """One injury for the page, the cards, the reminders and the coach."""
    days = lambda iso: (today - du._d(iso)).days
    mine, way, now = bout(i) or i["readings"][-1:], path(i), stage(i)
    scores = [r["pain"] for r in mine]
    earlier = [r["pain"] for r in mine[:-1] if (du._d(mine[-1]["date"]) - du._d(r["date"])).days <= 14]
    trend = "" if not earlier else "easing" if scores[-1] < earlier[0] else "worse" if scores[-1] > earlier[0] else "no change"
    began = (i.get("flares") or [i["started"]])[-1]
    lasted = (du._d(i["healed"]) - du._d(began)).days if i.get("healed") else days(began)
    todos = [{**{k: t.get(k) for k in ("id", "text", "every", "on")}, "due": due(t, today), "ticked": today.isoformat() in t["done"],
              "week": sum(0 <= days(d) < 7 for d in t["done"])} for t in i.get("todos") or [] if t["every"] != "once" or not t["done"] or today.isoformat() in t["done"]]
    have = {t["text"] for t in todos}
    s = {**{k: i.get(k) for k in ("id", "area", "side", "what", "started", "avoid", "readings", "healed")},
         "name": name(i), "pain": scores[-1], "days": lasted, "rated_days_ago": days(i["readings"][-1]["date"]), "trend": trend,
         "effect": "" if i.get("healed") else effect(i),
         "stage": now, "stage_label": STAGES[now], "stage_days": days(i.get("stage_since") or opened(i)),
         "path": [{"key": k, "label": STAGES[k], "state": "done" if n < way.index(now) else "now" if k == now else "todo"} for n, k in enumerate(way)],
         "next": next_stage(i, runs, today), "step": progress(i, runs, today) if now == "return" else None,
         "back_off": now in ("rebuild", "return") and scores[-1] >= NO_RUN_PAIN,
         "todos": todos, "ideas": [e for e in EXERCISES.get(i["area"], []) if e not in have] if now in ("rebuild", "return") else [],
         "watch": watch(i, today), "flares": len(i.get("flares") or []), "closings": i.get("closings") or [],
         "physio": not i.get("healed") and not i.get("physio") and scores[-1] > 0 and (lasted >= PHYSIO_AFTER_DAYS or trend == "worse" or scores[-1] >= 6)}
    return {**s, "actions": _actions(i, s, today)}
