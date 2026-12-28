"""
Keeping the coach cheap to run. Every step of an answer sends the whole conversation to
the model again, so what's kept in it matters more than what's asked. Pure, no I/O.

Repeated input costs a tenth of the price while the start of the request stays exactly the
same, so old turns are slimmed a few at a time, not a little on every message.
"""
from __future__ import annotations

from datetime import datetime
from typing import Any, Iterable

from google.genai.types import Content, Part

MAX_STEPS = 15   # model calls for one message; a normal answer takes two to five
MAX_ROWS = 200   # rows of data handed to the model at once
MAX_SCAN = 10**9  # bytes one of the coach's own queries may read; the tables are far smaller
SLIM_EVERY = 4   # turns


def _is_question(c: Content) -> bool:
    return c.role == "user" and not any(p.function_response for p in c.parts or [])


def _shown(response: Any) -> str:
    card = response.get("card") if isinstance(response, dict) else None
    # What became of an offer is in a later message, so it isn't guessed at here.
    return f"[{'Offered' if card['type'] == 'action' else 'Showed'}: {card['title']}]" if card else ""


def _slim_turn(turn: list[Content]) -> list[Content]:
    """What was said, without the data it was worked out from. Google's advice is to keep all
    of an old turn's tool use or none of it, so the calls and thoughts go too."""
    ask = [Part(text="[Sent a photo]") if p.inline_data else p for p in turn[0].parts or []]
    shown, said = [], []
    for c in turn[1:]:
        parts = c.parts or []
        shown += [s for p in parts if p.function_response and (s := _shown(p.function_response.response))]
        if not any(p.function_call or p.function_response for p in parts):
            said += [p.text for p in parts if p.text and not p.thought]
    reply = " ".join(["".join(said).strip(), *shown]).strip()
    return [Content(role="user", parts=ask)] + ([Content(role="model", parts=[Part(text=reply)])] if reply else [])


def slim(contents: list[Content]) -> list[Content]:
    """Drop looked-up data and photos from older turns. The current turn and one to four
    before it stay whole, so "move that one to Thursday" still works."""
    starts = [i for i, c in enumerate(contents) if _is_question(c)]
    old = max(0, (len(starts) - 2) // SLIM_EVERY * SLIM_EVERY)
    if not old:
        return contents
    out = list(contents[:starts[0]])
    for a, b in zip(starts[:old], starts[1:old + 1]):
        out += _slim_turn(contents[a:b])
    return out + list(contents[starts[old]:])


def _cell(v: Any) -> str:
    if v is None:
        return ""
    if isinstance(v, float):
        return f"{v:.2f}".rstrip("0").rstrip(".")
    if isinstance(v, datetime):
        return v.strftime("%Y-%m-%d %H:%M")
    return str(v).replace("|", "/").replace("\n", " ")


def table(rows: Iterable[dict]) -> str:
    """Rows with the column names written once, not on every row."""
    rows = list(rows)
    if not rows:
        return "Query returned no results."
    cols = [c for c in rows[0] if any(r[c] is not None for r in rows)]
    empty = [c for c in rows[0] if c not in cols]
    lines = ["|".join(cols), *("|".join(_cell(r[c]) for c in cols) for r in rows[:MAX_ROWS])]
    if empty:
        lines.append(f"(No values for: {', '.join(empty)})")
    if len(rows) > MAX_ROWS:
        lines.append(f"(First {MAX_ROWS} of {len(rows)} rows. Add up or average in the query to see the rest.)")
    return "\n".join(lines)


class Tally:
    """Tokens used by one answer, for the logs."""

    def __init__(self) -> None:
        self.steps = self.sent = self.repeated = self.written = 0

    def add(self, usage: Any) -> None:
        if not usage:
            return
        self.steps += 1
        self.sent += usage.prompt_token_count or 0
        self.repeated += usage.cached_content_token_count or 0
        self.written += (usage.candidates_token_count or 0) + (usage.thoughts_token_count or 0)

    def __str__(self) -> str:
        return f"steps={self.steps} input={self.sent} cached={self.repeated} output={self.written}"
