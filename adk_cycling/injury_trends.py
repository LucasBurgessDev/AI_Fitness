"""
Patterns across injuries: the same thing coming back, running building too fast before it
started, one that's stuck, or a niggle nobody has logged as an injury. Pure.

Each is {key, tone: warn|info|good, title, text, fresh}. Fresh ones lead the catch-up deck.
These are things to look into, never proof of a cause.
"""
from __future__ import annotations

from datetime import date, timedelta
from statistics import mean, median
from typing import Any, Optional

import duathlon as du
import injuries as inj

YEAR = 365
STUCK_DAYS = 14


def bouts(items: list[dict]) -> list[dict[str, Any]]:
    """Every separate time something was hurt, oldest first. One injury that flared up
    while it was being watched is two."""
    out = []
    for i in items:
        ends = [c["date"] for c in i.get("closings") or []] or ([i["healed"]] if i.get("healed") else [])
        for n, start in enumerate([i["started"], *(i.get("flares") or [])]):
            end = ends[n] if n < len(ends) else ""
            out.append({"injury": i, "place": (i["area"], i.get("side") or "", (i.get("what") or "").lower() if i["area"] == "other" else ""), "start": start, "end": end})
    return sorted(out, key=lambda b: b["start"])


def _dates(xs: list[str]) -> str:
    said = [f"{du._d(x):%-d %B}" for x in xs]
    return said[0] if len(said) == 1 else f"{', '.join(said[:-1])} and {said[-1]}"


def _nth(n: int) -> str:
    return {2: "second", 3: "third", 4: "fourth", 5: "fifth"}.get(n, f"{n}th")


def _jump(start: str, acts: list[dict]) -> Optional[tuple[float, float]]:
    """Kilometres run in the week before, when that was well up on the month before it."""
    s = du._d(start)
    km = lambda a, b: sum((x.get("distance_m") or 0) / 1000 for x in acts if du.sport(x["activity_type"]) == "run" and s - timedelta(days=a) <= du._d(x["date"]) < s - timedelta(days=b))
    week, usual = km(7, 0), km(35, 7) / 4
    return (week, usual) if usual >= 3 and week >= 1.3 * usual and week - usual >= 2 else None


def find(items: list[dict], acts: list[dict], body_log: dict[str, dict], today: date) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    ago = lambda iso: (today - du._d(iso)).days

    def add(key: str, tone: str, title: str, text: str, fresh: bool = False) -> None:
        out.append({"key": key, "tone": tone, "title": title, "text": text, "fresh": fresh})

    every = [b for b in bouts(items) if ago(b["start"]) <= YEAR]
    # ── The same thing again ──
    for place in dict.fromkeys(b["place"] for b in every):
        mine = [b for b in every if b["place"] == place]
        if len(mine) < 2:
            continue
        last, i = mine[-1], mine[-1]["injury"]
        text = f"It started on {_dates([b['start'] for b in mine])}."
        took = [(du._d(b["end"]) - du._d(b["start"])).days for b in mine if b["end"]]
        if took:
            text += f" It usually takes about {max(1, round(median(took)))} day{'s' if round(median(took)) > 1 else ''} to heal."
        closed = [c for b in mine for c in b["injury"].get("closings") or []]
        for k, said in (("cause", "You put it down to"), ("helped", "What helped last time")):
            word = next((c[k] for c in reversed(closed) if c.get(k)), "")
            text += f" {said}: {word.rstrip('.')}." if word else ""
        text += " One that keeps returning is worth a physio, even while it feels fine."
        add(f"again-{'-'.join(x for x in place if x)}", "warn", f"{inj.name(i)}: {_nth(len(mine))} time in a year", text, not last["end"] and ago(last["start"]) <= 7)

    # ── Too much, too soon ──
    jumps = [(b, j) for b in every if b["injury"]["area"] in du.LOWER_LIMB and (j := _jump(b["start"], acts))]
    if jumps:
        b, (week, usual) = jumps[-1]
        many = len(jumps) > 1
        add("jump", "warn", "Your injuries follow big running weeks" if many else f"You ran more than usual before your {inj.low(b['injury'])} started",
            (f"{len(jumps)} of them started after one. The latest: " if many else "") + f"{week:.0f} km in the week before, against a usual {usual:.0f}. "
            "It isn't proof, but adding distance slowly is the best protection there is.", ago(b["start"]) <= 7)

    for i in inj.active(items):
        scores, who = inj.bout(i), inj.low(i)
        # ── Worse after a session ──
        for sport, word in (("run", "running"), ("ride", "riding")):
            on = {str(a["date"])[:10] for a in acts if du.sport(a["activity_type"]) == sport} | ({r["date"] for r in scores if r.get("run")} if sport == "run" else set())
            after = [r["pain"] for r in scores if (du._d(r["date"]) - timedelta(days=1)).isoformat() in on]
            other = [r["pain"] for r in scores if (du._d(r["date"]) - timedelta(days=1)).isoformat() not in on]
            if len(after) >= 3 and len(other) >= 3 and mean(after) - mean(other) >= 1:
                add(f"after-{sport}-{i['id']}", "warn", f"{inj.name(i)}: worse the day after {word}",
                    f"It averages {mean(after):.1f} out of 10 the day after, and {mean(other):.1f} on other days. Shorter and easier, or a few days off it, should show whether that's the reason.")
        # ── Going nowhere ──
        recent = [r["pain"] for r in scores if ago(r["date"]) <= STUCK_DAYS]
        if ago(inj.opened(i)) >= STUCK_DAYS and len(recent) >= 4 and recent[-1] >= 2 and recent[-1] >= recent[0]:
            add(f"stuck-{i['id']}", "warn", f"{inj.name(i)}: no better in two weeks", f"It was {recent[0]} out of 10 and it's now {recent[-1]}. What you're doing isn't shifting it, so it's time to get it looked at.")

    # ── Sore spots that were never tracked ──
    tracked = {i["area"] for i in items if not i.get("healed") or inj.watch(i, today)}
    seen: dict[str, set] = {}
    for back in range(28):
        iso = (today - timedelta(days=back)).isoformat()
        for n in (body_log.get(iso) or {}).get("niggles") or []:
            if not any(i["area"] == n["area"] and i["started"] <= iso <= (i.get("healed") or iso) for i in items):  # not already part of one
                seen.setdefault(n["area"], set()).add(iso)
    for area, on in seen.items():
        if len(on) >= 3 and area not in tracked and area != "other":
            add(f"niggle-{area}", "warn", f"Your {area} keeps coming up", f"You've logged it as sore on {len(on)} days in the last four weeks, but it isn't being tracked. Track it and your plan will work around it.", ago(max(on)) <= 2)

    half = [b for b in every if ago(b["start"]) <= 182]
    if len(half) >= 3 and len({b["place"] for b in half}) >= 3:
        add("many", "info", f"{len(half)} injuries in six months", "They're in different places, which usually points to the overall load rather than one weak spot. Sleep, easy weeks and strength work all help.")
    return sorted(out, key=lambda t: not t["fresh"])
