"""What the coach sends to the model, run through the real agent library with a pretend model."""
import asyncio
from types import SimpleNamespace

import pytest
from google.adk.models import BaseLlm, LlmResponse
from google.genai.types import Content, FunctionCall, FunctionResponse, GenerateContentResponseUsageMetadata, Part

import agent
import coach_costs as cc

SEEN: list = []


def ask(t):
    return Content(role="user", parts=[Part(text=t)])


def turn(n):
    return [ask(f"q{n}"), Content(role="model", parts=[Part(function_call=FunctionCall(name="t", args={}), thought_signature=b"s")]),
            Content(role="user", parts=[Part(function_response=FunctionResponse(name="t", response={"card": {"type": "action", "title": f"Ride {n}"}, "big": "x" * 5000}))]),
            Content(role="model", parts=[Part(text="hmm", thought=True), Part(text=f"a{n}", thought_signature=b"s")])]


def convo(n):
    return [c for i in range(n) for c in turn(i)] + [ask("now")]


def test_short_conversations_are_left_alone():
    for n in range(5):
        assert cc.slim(convo(n)) == convo(n)


def test_older_turns_keep_what_was_said_and_offered_only():
    out = cc.slim(convo(5))
    assert [c.parts[0].text for c in out[:4]] == ["q0", "a0 [Offered: Ride 0]", "q1", "a1 [Offered: Ride 1]"]
    old = out[:8]
    assert not any(p.function_call or p.function_response or p.thought or p.thought_signature for c in old for p in c.parts)
    assert out[8:] == turn(4) + [ask("now")]  # the last turn is whole


def test_photos_leave_with_their_turn():
    c = convo(5)
    c[0] = Content(role="user", parts=[Part.from_bytes(data=b"jpg", mime_type="image/jpeg"), Part(text="lunch")])
    assert [p.text for p in cc.slim(c)[0].parts] == ["[Sent a photo]", "lunch"]
    assert c[0].parts[0].inline_data  # the conversation itself isn't changed


def test_the_start_of_the_request_stays_the_same_between_slimmings():
    """That's what earns the cheaper price for repeated input."""
    changed = [n for n in range(1, 20) if cc.slim(convo(n))[:len(cc.slim(convo(n - 1))) - 1] != cc.slim(convo(n - 1))[:-1]]
    assert changed == [5, 9, 13, 17]
    assert len(str(cc.slim(convo(19)))) < len(str(convo(19))) / 4


def test_tables_say_each_column_once_and_own_up_to_gaps():
    rows = [{"date": f"d{i}", "rhr": 50.126, "power": None, "zero": 0} for i in range(3)]
    assert cc.table(rows).splitlines() == ["date|rhr|zero", "d0|50.13|0", "d1|50.13|0", "d2|50.13|0", "(No values for: power)"]
    assert "First 200 of 300 rows" in cc.table(rows * 100)
    assert cc.table([]) == "Query returned no results."


class Pretend(BaseLlm):
    loop: bool = False

    async def generate_content_async(self, llm_request, stream=False):
        SEEN.append([c.model_copy(deep=True) for c in llm_request.contents])
        last = llm_request.contents[-1].parts[0]
        call = self.loop or not last.function_response
        part = Part(function_call=FunctionCall(name="get_week_plan", args={})) if call else Part(text="Here you go.")
        yield LlmResponse(content=Content(role="model", parts=[part]),
                          usage_metadata=GenerateContentResponseUsageMetadata(prompt_token_count=100, cached_content_token_count=60, candidates_token_count=5, thoughts_token_count=2))


@pytest.fixture
def coach(monkeypatch):
    SEEN.clear()
    import season_data
    monkeypatch.setattr(season_data, "get_week_plan", lambda: {"days": "y" * 3000})
    make = agent._make_runner

    def runner(loop):
        r = make("Be kind.")
        r.agent.model = Pretend(model="pretend", loop=loop)
        monkeypatch.setattr(agent, "_get_runner", lambda *a, **k: r)
    return runner


async def _say(text, session):
    return [e async for e in agent.run_agent_stream(text, session)][-1]


def test_a_real_conversation_stops_growing(coach, caplog):
    coach(loop=False)

    async def chat():
        return [await _say(f"question {i}", "long") for i in range(10)]
    with caplog.at_level("INFO"):
        assert all(d["response"] == "Here you go." for d in asyncio.run(chat()))
    data = [sum(bool(p.function_response) for c in s for p in c.parts) for s in SEEN]
    assert max(data) <= 5 and len(SEEN) == 20  # it would be ten
    assert "question 0" in str(SEEN[-1])
    assert "steps=2 input=200 cached=120 output=14" in caplog.text


def test_a_coach_going_round_in_circles_is_stopped(coach):
    coach(loop=True)
    done = asyncio.run(_say("hello", "circles"))
    assert done["type"] == "done" and "one part of it" in done["response"] and len(SEEN) == cc.MAX_STEPS


def test_the_coachs_own_queries_have_a_limit(monkeypatch):
    got = {}

    class Client:
        def __init__(self, **k): pass
        def query(self, sql, job_config=None):
            got["max"] = job_config.maximum_bytes_billed
            return SimpleNamespace(result=lambda: [{"a": 1}])
    monkeypatch.setattr(agent.bigquery, "Client", Client)
    assert agent.query_garmin_data("SELECT 1 AS a -- limit test") == "a\n1" and got["max"] == cc.MAX_SCAN
