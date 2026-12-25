"""
Injuries, tracked from the day they're reported until they've healed. Pure: the list lives
in season_store under "injuries", and today's date comes in as an argument.

A pain score in the daily body check only counts for that day. An injury's latest score
stands until there's a newer one, so a sore knee nobody mentions on Tuesday is still a
sore knee on Tuesday.

One injury: {id, area, side, what, started, avoid: ["run", "ride"], readings: [{date, pain, note}], healed: date or ""}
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
ASK_AFTER_DAYS = 2     # a score this old needs refreshing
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


def avoid(items: list[dict]) -> list[str]:
    """What to leave out of training for now. Without running there's no strength either:
    the routine is mostly legs."""
    out = {k for i in active(items) for k in i.get("avoid") or []}
    if any(i["area"] in du.LOWER_LIMB and pain(i) >= NO_RUN_PAIN for i in active(items)):
        out.add("run")
    return sorted(out | ({"strength"} if "run" in out else set()))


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


def find(items: list[dict], area: str, side: str = "", what: str = "") -> Optional[dict]:
    """The active injury they mean, or None if it's a new one."""
    same = [i for i in active(items) if i["area"] == area and (not side or not i.get("side") or i["side"] == side)]
    if area == "other" and what:
        same = [i for i in same if (i.get("what") or "").lower() == what.lower()]
    if len(same) > 1:
        raise ValueError("There's more than one like that. Say which: " + ", ".join(name(i) for i in same) + ".")
    return same[0] if same else None


def read(i: dict, score: int, note: str, today: date) -> None:
    """Today's score, replacing an earlier one from today."""
    iso = today.isoformat()
    before = next((r for r in i["readings"] if r["date"] == iso), {})
    i["readings"] = [r for r in i["readings"] if r["date"] != iso] + [{"date": iso, "pain": score, "note": note or before.get("note", "")}]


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
    new = found is None
    if new:
        if do != "active":
            raise ValueError("There's no injury like that being tracked.")
        if score < 0:
            raise ValueError("Ask how bad the pain is out of 10 first.")
        found = {"id": uuid4().hex[:12], "area": area, "side": side, "what": what, "started": today.isoformat(), "avoid": [], "readings": [], "healed": ""}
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
        found["healed"] = today.isoformat()
    elif score >= 0 or note:
        read(found, score if score >= 0 else pain(found), note, today)
    return items, found, new


def effect(i: dict) -> str:
    """What this one injury is doing to the plan, in words."""
    told, score, leg = i.get("avoid") or [], pain(i), i["area"] in du.LOWER_LIMB
    if score >= 6:
        return "No training until this eases." + (" No running or leg strength in your plan either." if leg or "run" in told else "")
    if "run" in told and "ride" in told:
        return "No running or riding in your plan until you say it's fine again."
    if "run" in told:
        return "No running in your plan until you say it's fine again."
    runs = f"No running or leg strength in your plan until it's {NO_RUN_PAIN - 1} or below."
    if "ride" in told:
        return ("No riding in your plan until you say it's fine again." + (f" {runs}" if leg and score >= NO_RUN_PAIN else ""))
    if leg and score >= NO_RUN_PAIN:
        return runs + " Easy riding only if it's pain-free."
    return "Your plan carries on as normal. Stop if it gets worse."


def summary(i: dict, today: date) -> dict[str, Any]:
    """One injury for the page, the coach and the cards."""
    days = lambda iso: (today - du._d(iso)).days
    scores = [r["pain"] for r in i["readings"]]
    earlier = [r["pain"] for r in i["readings"][:-1] if (du._d(i["readings"][-1]["date"]) - du._d(r["date"])).days <= 14]
    trend = "" if not earlier else "easing" if scores[-1] < earlier[0] else "worse" if scores[-1] > earlier[0] else "no change"
    lasted = (du._d(i["healed"]) - du._d(i["started"])).days if i.get("healed") else days(i["started"])
    return {**{k: i.get(k) for k in ("id", "area", "side", "what", "started", "avoid", "readings", "healed")},
            "name": name(i), "pain": scores[-1], "days": lasted, "rated_days_ago": days(i["readings"][-1]["date"]), "trend": trend,
            "effect": "" if i.get("healed") else effect(i),
            "physio": not i.get("healed") and scores[-1] > 0 and (lasted >= PHYSIO_AFTER_DAYS or trend == "worse" or scores[-1] >= 6)}
