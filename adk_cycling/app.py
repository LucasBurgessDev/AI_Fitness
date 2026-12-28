from __future__ import annotations

import logging
import os
import struct
import zlib
from typing import Optional
from uuid import uuid4

import httpx
from fastapi import FastAPI, File, Form, HTTPException, Request, UploadFile
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, Response, StreamingResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from google_auth_oauthlib.flow import Flow
from itsdangerous import BadSignature, URLSafeSerializer

import profile as profile_store

LOGGER = logging.getLogger(__name__)
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO").upper())

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
GOOGLE_CLIENT_ID = os.environ["GOOGLE_CLIENT_ID"]
GOOGLE_CLIENT_SECRET = os.environ["GOOGLE_CLIENT_SECRET"]
ALLOWED_EMAILS = {e.strip().lower() for e in os.environ["ALLOWED_EMAIL"].split(",") if e.strip()}
SECRET_KEY = os.environ["SECRET_KEY"]
PROJECT_ID = os.environ.get("PROJECT_ID", "health-data-482722")
REDIRECT_URI = os.getenv("REDIRECT_URI", "http://localhost:8080/auth/callback")
# Only mark cookies Secure when actually served over HTTPS — local dev uses plain http://localhost
# and browsers silently drop Secure cookies there, which would break login entirely.
_COOKIE_SECURE = REDIRECT_URI.startswith("https://")
SESSION_MAX_AGE = 86400 * 7
GARMIN_JOB_NAME = os.getenv("GARMIN_JOB_NAME", "garmin-fitness-daily")
GARMIN_JOB_REGION = os.getenv("GARMIN_JOB_REGION", "europe-west2")
MORNING_SHEET_ID = os.getenv("MORNING_SHEET_ID", "")
EVENING_SHEET_ID = os.getenv("EVENING_SHEET_ID", "")

SCOPES = [
    "openid",
    "https://www.googleapis.com/auth/userinfo.email",
    "https://www.googleapis.com/auth/userinfo.profile",
    "https://www.googleapis.com/auth/calendar",
]

# ---------------------------------------------------------------------------
# App setup
# ---------------------------------------------------------------------------
app = FastAPI(title="Health Coach")
app.mount("/static", StaticFiles(directory=os.path.join(os.path.dirname(__file__), "static")), name="static")
templates = Jinja2Templates(directory=os.path.join(os.path.dirname(__file__), "templates"))
# Jinja2 3.1.4+ uses (name, globals_dict) as cache key — dict is unhashable.
# Disabling the LRU cache avoids the TypeError entirely.
templates.env.cache = None
signer = URLSafeSerializer(SECRET_KEY)


# ---------------------------------------------------------------------------
# Auth helpers
# ---------------------------------------------------------------------------

def _get_flow() -> Flow:
    client_config = {
        "web": {
            "client_id": GOOGLE_CLIENT_ID,
            "client_secret": GOOGLE_CLIENT_SECRET,
            "auth_uri": "https://accounts.google.com/o/oauth2/auth",
            "token_uri": "https://oauth2.googleapis.com/token",
            "redirect_uris": [REDIRECT_URI],
        }
    }
    flow = Flow.from_client_config(client_config, scopes=SCOPES)
    flow.redirect_uri = REDIRECT_URI
    return flow


def _get_session(request: Request) -> Optional[dict]:
    cookie = request.cookies.get("session")
    if not cookie:
        return None
    try:
        return signer.loads(cookie)
    except BadSignature:
        return None


def _require_session(request: Request) -> dict:
    session = _get_session(request)
    if not session:
        raise HTTPException(status_code=401, detail="Not authenticated")
    return session


@app.middleware("http")
async def _renew_session_cookie(request: Request, call_next):
    """Slide the session cookie's expiry forward on every authenticated request.

    Without this, the cookie set once at login expires exactly 7 days later no matter
    how often the user is actively using the app — this turns that hard cutoff into an
    inactivity timeout instead.
    """
    response = await call_next(request)
    if request.url.path == "/logout":
        return response
    session = _get_session(request)
    if session:
        response.set_cookie(
            "session", signer.dumps(session), httponly=True, samesite="lax",
            secure=_COOKIE_SECURE, max_age=SESSION_MAX_AGE,
        )
    return response


# ---------------------------------------------------------------------------
# Auth routes
# ---------------------------------------------------------------------------

@app.get("/login", response_class=HTMLResponse)
async def login_page(request: Request):
    return templates.TemplateResponse(request, "login.html")


@app.get("/auth/start")
async def auth_start():
    import hashlib
    import secrets

    code_verifier = secrets.token_urlsafe(64)
    code_challenge = (
        __import__("base64")
        .urlsafe_b64encode(hashlib.sha256(code_verifier.encode()).digest())
        .rstrip(b"=")
        .decode()
    )

    flow = _get_flow()
    auth_url, _ = flow.authorization_url(
        prompt="consent",
        access_type="offline",
        code_challenge=code_challenge,
        code_challenge_method="S256",
    )

    redirect = RedirectResponse(auth_url)
    redirect.set_cookie(
        "pkce_cv",
        signer.dumps(code_verifier),
        httponly=True,
        samesite="lax",
        secure=_COOKIE_SECURE,
        max_age=600,
    )
    return redirect


@app.get("/auth/callback")
async def auth_callback(request: Request, code: str):
    code_verifier: str | None = None
    signed_cv = request.cookies.get("pkce_cv")
    if signed_cv:
        try:
            code_verifier = signer.loads(signed_cv)
        except BadSignature:
            pass

    flow = _get_flow()
    fetch_kwargs: dict = {"code": code}
    if code_verifier:
        fetch_kwargs["code_verifier"] = code_verifier
    flow.fetch_token(**fetch_kwargs)
    credentials = flow.credentials

    async with httpx.AsyncClient() as client:
        resp = await client.get(
            "https://www.googleapis.com/oauth2/v2/userinfo",
            headers={"Authorization": f"Bearer {credentials.token}"},
        )
    userinfo = resp.json()
    email = userinfo.get("email", "")

    if email.lower() not in ALLOWED_EMAILS:
        raise HTTPException(status_code=403, detail=f"Access denied for {email}")

    import calendar_store
    calendar_store.save_tokens(email, credentials)

    session_cookie = signer.dumps({"email": email})
    response = RedirectResponse("/")
    response.set_cookie(
        "session", session_cookie, httponly=True, samesite="lax",
        secure=_COOKIE_SECURE, max_age=SESSION_MAX_AGE,
    )
    response.delete_cookie("pkce_cv")
    return response


@app.get("/logout")
async def logout():
    response = RedirectResponse("/login")
    response.delete_cookie("session")
    return response


# ---------------------------------------------------------------------------
# Main routes
# ---------------------------------------------------------------------------

@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    session = _get_session(request)
    if not session:
        return RedirectResponse("/login")
    return RedirectResponse("/goals")


@app.get("/chat", response_class=HTMLResponse)
async def chat_page(request: Request):
    session = _get_session(request)
    if not session:
        return RedirectResponse("/login")
    return templates.TemplateResponse(request, "chat.html", {"email": session["email"]})


@app.post("/chat")
async def chat(request: Request):
    session = _require_session(request)

    body = await request.json()
    message = body.get("message", "").strip()
    session_id = body.get("session_id", "").strip()
    if not message:
        raise HTTPException(status_code=400, detail="message is required")
    if not session_id:
        raise HTTPException(status_code=400, detail="session_id is required")

    from agent import run_agent

    try:
        response_text = await run_agent(message, session_id=session_id, user_email=session["email"])
    except Exception as e:
        LOGGER.exception("Agent error: %s", e)
        raise HTTPException(status_code=500, detail="Agent error — please try again")

    return JSONResponse({"response": response_text})


@app.post("/chat/stream")
async def chat_stream(request: Request):
    session = _require_session(request)
    body = await request.json()
    import chat_photos
    message = str(body.get("message") or "").strip()
    session_id = str(body.get("session_id") or "").strip()
    photos = [str(p) for p in body.get("photos") or []][:chat_photos.MAX_PER_MESSAGE]
    if not message and not photos:
        raise HTTPException(status_code=400, detail="message is required")
    if not session_id:
        raise HTTPException(status_code=400, detail="session_id is required")

    email = session["email"]

    async def event_stream():
        import json
        from agent import run_agent_stream
        try:
            async for evt in run_agent_stream(message, session_id, email, photos):
                yield f"data: {json.dumps(evt)}\n\n"
        except Exception as e:
            LOGGER.exception("Agent stream error: %s", e)
            yield f"data: {json.dumps({'type': 'error', 'message': 'Agent error — please try again'})}\n\n"

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.post("/api/chat/photo")
async def api_chat_photo(request: Request, session_id: str = Form(...), file: UploadFile = File(...)):
    """Keep a photo with a conversation. Returns its id, to send with the message."""
    session = _require_session(request)
    import asyncio
    import chat_photos
    raw = await file.read(chat_photos.MAX_BYTES + 1)
    if len(raw) > chat_photos.MAX_BYTES:
        raise HTTPException(status_code=413, detail="That photo is too big. 15 MB is the most.")
    try:
        photo_id = await asyncio.to_thread(chat_photos.save, session["email"], session_id, raw)
    except ValueError:
        raise HTTPException(status_code=400, detail="That doesn't look like a photo.")
    except Exception as exc:
        LOGGER.exception("Chat photo upload error: %s", exc)
        raise HTTPException(status_code=500, detail="Couldn't send that photo. Try again.")
    return JSONResponse({"id": photo_id})


@app.get("/api/chat/photo/{session_id}/{photo_id}")
async def api_chat_photo_get(request: Request, session_id: str, photo_id: str):
    session = _require_session(request)
    import asyncio
    import chat_photos
    try:
        data = await asyncio.to_thread(chat_photos.load, session["email"], session_id, photo_id)
    except ValueError:
        data = None
    if data is None:
        raise HTTPException(status_code=404, detail="Photo not found")
    return Response(data, media_type="image/jpeg", headers={"Cache-Control": "private, max-age=86400"})


@app.get("/api/chat/chart")
async def api_chat_chart(request: Request, metrics: str, days: int = 30):
    """Redraw a chart over a different stretch of time."""
    _require_session(request)
    import asyncio
    import coach_cards
    try:
        return JSONResponse(await asyncio.to_thread(coach_cards.chart, metrics.split(","), days))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.get("/api/chat/card/{name}")
async def api_chat_card(request: Request, name: str):
    _require_session(request)
    import asyncio
    import coach_cards
    if name not in coach_cards.CARDS:
        raise HTTPException(status_code=404, detail="No such card")
    try:
        return JSONResponse(await asyncio.to_thread(coach_cards.CARDS[name], ""))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


_actions_running: set = set()


@app.post("/api/chat/action")
async def api_chat_action(request: Request):
    """Do, or turn down, something the coach offered. The saved offer decides what runs."""
    session = _require_session(request)
    import asyncio
    import agent
    import bq_cache
    import coach_actions
    import session_store
    body = await request.json()
    session_id, card_id = str(body.get("session_id") or ""), str(body.get("card_id") or "")
    if card_id in _actions_running:
        raise HTTPException(status_code=409, detail="Already on it. Give it a moment.")
    _actions_running.add(card_id)  # before reading its state, so a double tap can't do it twice
    try:
        conversation = await asyncio.to_thread(session_store.load_session, session["email"], session_id)
        card = next((c for m in (conversation or {}).get("messages", []) for c in m.get("cards") or []
                     if c["id"] == card_id and c["type"] == "action"), None)
        if card is None:
            raise HTTPException(status_code=404, detail="That offer has gone. Ask your coach again.")
        if card["state"] != "open":
            return JSONResponse(card)
        if body.get("dismiss"):
            card = {**card, "state": "dismissed"}
        else:
            result = await asyncio.to_thread(coach_actions.run, session["email"], card)
            card = {**card, "state": "done", "result": result}
            if card["kind"] != "calendar":  # an event changes none of the app's own data
                bq_cache.clear()
        try:
            await asyncio.to_thread(session_store.update_card, session["email"], session_id, card)
        except Exception as exc:  # it happened, so don't invite a second go
            LOGGER.error("Could not save the state of an offer: %s", exc)
        agent.note_action(session_id, card)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        LOGGER.exception("Coach action failed: %s", exc)
        raise HTTPException(status_code=500, detail="Couldn't do that. Nothing was changed.")
    finally:
        _actions_running.discard(card_id)
    return JSONResponse(card)


# ---------------------------------------------------------------------------
# Session routes
# ---------------------------------------------------------------------------

@app.get("/sessions")
async def list_sessions(request: Request):
    session = _require_session(request)
    import session_store
    sessions = session_store.list_sessions(session["email"])
    return JSONResponse(sessions)


@app.post("/sessions")
async def create_session(request: Request):
    session = _require_session(request)
    import session_store
    new_id = str(uuid4())
    sess = session_store.create_session(session["email"], new_id)
    return JSONResponse({"session_id": sess["session_id"], "title": sess["title"]})


@app.get("/sessions/{session_id}")
async def get_session(request: Request, session_id: str):
    session = _require_session(request)
    import session_store
    data = session_store.load_session(session["email"], session_id)
    if data is None:
        raise HTTPException(status_code=404, detail="Session not found")
    return JSONResponse({
        "session_id": data.get("session_id"),
        "title": data.get("title"),
        "messages": data.get("messages", []),
    })


@app.patch("/sessions/{session_id}")
async def rename_session(request: Request, session_id: str):
    session = _require_session(request)
    body = await request.json()
    new_title = body.get("title", "").strip()
    if not new_title:
        raise HTTPException(status_code=400, detail="title is required")
    import session_store
    session_store.rename_session(session["email"], session_id, new_title)
    return JSONResponse({"session_id": session_id, "title": new_title[:80]})


@app.delete("/sessions/{session_id}")
async def delete_session(request: Request, session_id: str):
    session = _require_session(request)
    import session_store
    from agent import evict_session
    session_store.delete_session(session["email"], session_id)
    try:
        import chat_photos
        chat_photos.delete_all(session["email"], session_id)
    except Exception as exc:
        LOGGER.error("Could not delete a conversation's photos: %s", exc)
    evict_session(session_id)
    return JSONResponse({"deleted": session_id})


# ---------------------------------------------------------------------------
# Settings routes
# ---------------------------------------------------------------------------

@app.get("/settings", response_class=HTMLResponse)
async def settings_get(request: Request):
    session = _get_session(request)
    if not session:
        return RedirectResponse("/login")
    p = profile_store.load()
    return templates.TemplateResponse(
        request, "settings.html",
        {"email": session["email"], "profile": p, "saved": False, "error": None},
    )


@app.get("/api/garmin/sessions")
async def api_garmin_sessions(request: Request):
    """Whether the app's sessions go to their Garmin, and how that's going."""
    _require_session(request)
    import asyncio
    import garmin_send
    try:
        return JSONResponse(await asyncio.to_thread(garmin_send.status))
    except Exception as exc:
        LOGGER.warning("Garmin session status unavailable: %s", exc)
        raise HTTPException(status_code=502, detail="Couldn't check your Garmin sessions. Try again later.")


@app.post("/api/garmin/sessions")
async def api_garmin_sessions_switch(request: Request):
    """Switch sending on or off, and do it now. Off takes away what was sent."""
    _require_session(request)
    import asyncio
    import garmin_send
    body = await request.json()
    if not isinstance(body.get("on"), bool):
        raise HTTPException(status_code=400, detail="Choose on or off.")
    try:
        await asyncio.to_thread(garmin_send.switch, body["on"])
        await asyncio.to_thread(garmin_send.sync)
        return JSONResponse(await asyncio.to_thread(garmin_send.status))
    except Exception as exc:
        LOGGER.exception("Garmin session switch failed: %s", exc)
        raise HTTPException(status_code=502, detail="Couldn't change that. Try again.")


@app.get("/api/calendars")
async def api_calendars(request: Request):
    """The Google calendars they can add events to, for Settings."""
    session = _require_session(request)
    import asyncio
    import calendar_store
    try:
        found = await asyncio.to_thread(calendar_store.calendars, session["email"], True)
    except calendar_store.NotConnected:
        raise HTTPException(status_code=409, detail="Google Calendar isn't connected. Sign out and back in to connect it.")
    except Exception as exc:
        LOGGER.warning("Could not list calendars: %s", exc)
        raise HTTPException(status_code=502, detail="Couldn't load your calendars. Try again later.")
    return JSONResponse([{"id": "" if c["id"] == "primary" else c["id"], "name": c["name"]} for c in found if c["writable"]])


@app.post("/settings", response_class=HTMLResponse)
async def settings_post(request: Request):
    session = _get_session(request)
    if not session:
        return RedirectResponse("/login")

    form = await request.form()

    current_profile = profile_store.load()
    location_place = (form.get("location_place", "") or "").strip()
    current_location = current_profile.get("location") or {}
    location_error = None
    if location_place and location_place != current_location.get("place_name"):
        import weather
        geocoded = weather.geocode(location_place)
        if geocoded:
            location = geocoded
        else:
            # Keep old coordinates but the new text, so weather calls don't silently
            # use stale coords for a place name that no longer matches them.
            location = {**current_location, "place_name": location_place}
            location_error = f"Couldn't find '{location_place}' — kept the previous location."
    else:
        location = current_location or dict(profile_store.DEFAULTS["location"])

    _KPI_KEYS = [
        "weekly_cycling_km", "weekly_running_km", "weekly_hours",
        "weekly_active_days", "weekly_strength", "weekly_food_days", "weekly_steps",
        "target_weight_kg", "target_body_fat_pct",
    ]
    kpis = {}
    for k in _KPI_KEYS:
        enabled = form.get(f"kpi_{k}_enabled") == "true"
        try:
            target = float(form.get(f"kpi_{k}_target", "0") or "0")
        except ValueError:
            target = 0.0
        kpis[k] = {"target": target, "enabled": enabled}

    calendar = current_profile.get("calendar") or {}
    calendar_id = form.get("calendar_id", calendar.get("id", ""))
    if calendar_id != calendar.get("id", ""):
        import asyncio
        import calendar_store
        try:
            calendar = await asyncio.to_thread(calendar_store.find_calendar, session["email"], calendar_id) if calendar_id else {}
        except Exception as exc:
            LOGGER.warning("Could not change calendar: %s", exc)
            location_error = location_error or "Couldn't switch to that calendar. Everything else was saved."

    new_profile = {
        **current_profile,  # keep anything this form doesn't show
        "ftp": float(form.get("ftp", 191)),
        "weight_kg": float(form.get("weight_kg", 90)),
        "height_cm": int(float(form.get("height_cm", 178))),
        "age": int(float(form.get("age", 31))),
        "stats_date": form.get("stats_date", "").strip(),
        "goals": (form.get("goals", "") or "").strip(),
        "equipment": (form.get("equipment", "") or "").strip(),
        "location": location,
        "runs": runs if (runs := form.get("runs", current_profile.get("runs", ""))) in ("warm", "cold") else "",
        "commute_days": [i for i in range(5) if form.get(f"commute_{i}") == "true"] if form.get("commute_shown") else current_profile.get("commute_days", []),
        "calendar": {"id": calendar.get("id", ""), "name": calendar.get("name", "")},
        "reminders": {
            "morning_checkin_enabled": form.get("morning_checkin_enabled") == "true",
            "morning_checkin_time": form.get("morning_checkin_time", "07:30"),
            "training_reminder_enabled": form.get("training_reminder_enabled") == "true",
            "training_reminder_time": form.get("training_reminder_time", "17:00"),
            "evening_checkin_enabled": form.get("evening_checkin_enabled") == "true",
            "evening_checkin_time": form.get("evening_checkin_time", "21:00"),
            "injury_enabled": form.get("injury_enabled") == "true",
            "injury_time": form.get("injury_time", "18:30"),
            "week_plan_enabled": form.get("week_plan_enabled") == "true",
            "week_plan_time": form.get("week_plan_time", "18:00"),
            "weekly_digest_enabled": form.get("weekly_digest_enabled") == "true",
            "weekly_digest_time": form.get("weekly_digest_time", "19:00"),
            "skin_check_enabled": form.get("skin_check_enabled") == "true",
            "skin_check_time": form.get("skin_check_time", "10:00"),
            "skin_check_frequency_days": int(float(form.get("skin_check_frequency_days", 30) or 30)),
        },
        "kpis": kpis,
    }

    error = location_error
    saved = False
    try:
        profile_store.save(new_profile)
        # Invalidate cached runners so the agent picks up the new prompt immediately
        from agent import invalidate_sessions
        invalidate_sessions()
        saved = True
    except Exception as exc:
        error = str(exc)

    return templates.TemplateResponse(
        request, "settings.html",
        {"email": session["email"], "profile": new_profile, "saved": saved, "error": error},
    )


# ---------------------------------------------------------------------------
# Analytics routes
# ---------------------------------------------------------------------------

@app.get("/health", response_class=HTMLResponse)
async def health_analytics_page(request: Request):
    session = _get_session(request)
    if not session:
        return RedirectResponse("/login")
    return templates.TemplateResponse(request, "health_analytics.html", {"email": session["email"]})


@app.get("/cycling", response_class=HTMLResponse)
async def cycling_stats_page(request: Request):
    session = _get_session(request)
    if not session:
        return RedirectResponse("/login")
    return templates.TemplateResponse(request, "cycling_stats.html", {"email": session["email"]})


@app.get("/goals", response_class=HTMLResponse)
async def goals_page(request: Request):
    session = _get_session(request)
    if not session:
        return RedirectResponse("/login")
    return templates.TemplateResponse(request, "goals.html", {"email": session["email"]})


@app.get("/checkin", response_class=HTMLResponse)
async def checkin_page(request: Request):
    session = _get_session(request)
    if not session:
        return RedirectResponse("/login")
    import asyncio
    import duathlon
    import season_data
    hurt = (await asyncio.to_thread(season_data.get_injuries))["active"]
    return templates.TemplateResponse(
        request, "checkin.html", {"email": session["email"], "body_areas": duathlon.BODY_AREAS,
                                  "injuries": [{k: i[k] for k in ("id", "name", "area", "pain")} for i in hurt]},
    )


@app.get("/skin", response_class=HTMLResponse)
async def skin_page(request: Request):
    session = _get_session(request)
    if not session:
        return RedirectResponse("/login")
    import skin_regions
    return templates.TemplateResponse(
        request, "skin.html",
        {"email": session["email"], "regions": skin_regions.REGIONS},
    )


@app.get("/skin/{lesion_id}", response_class=HTMLResponse)
async def skin_lesion_page(request: Request, lesion_id: str):
    session = _get_session(request)
    if not session:
        return RedirectResponse("/login")
    return templates.TemplateResponse(
        request, "skin_lesion.html",
        {"email": session["email"], "lesion_id": lesion_id},
    )


# ---------------------------------------------------------------------------
# Training, races and the daily picture
# ---------------------------------------------------------------------------

def _season_page(request: Request, template: str):
    session = _get_session(request)
    if not session:
        return RedirectResponse("/login")
    return templates.TemplateResponse(request, template, {"email": session["email"]})


# Old addresses stay alive for bookmarks and notifications already on the phone.
@app.get("/today")
async def today_page():
    return RedirectResponse("/goals")


@app.get("/plan")
async def plan_page():
    return RedirectResponse("/training")


@app.get("/training", response_class=HTMLResponse)
async def training_page(request: Request):
    return _season_page(request, "training.html")


@app.get("/training/week", response_class=HTMLResponse)
async def week_page(request: Request):
    return _season_page(request, "week.html")


@app.get("/injuries", response_class=HTMLResponse)
async def injuries_page(request: Request):
    return _season_page(request, "injuries.html")


@app.get("/training/progress", response_class=HTMLResponse)
async def training_progress_page(request: Request):
    return _season_page(request, "training_analytics.html")


@app.get("/strength", response_class=HTMLResponse)
async def strength_page(request: Request):
    return _season_page(request, "strength.html")


@app.get("/mind", response_class=HTMLResponse)
async def mind_page(request: Request):
    return _season_page(request, "mind.html")


@app.get("/season", response_class=HTMLResponse)
async def season_page(request: Request):
    return _season_page(request, "season.html")


@app.get("/running", response_class=HTMLResponse)
async def running_page(request: Request):
    return _season_page(request, "running.html")


@app.get("/catchup", response_class=HTMLResponse)
async def catchup_page(request: Request):
    return _season_page(request, "catchup.html")


@app.get("/api/insights")
async def api_insights(request: Request):
    """Today's cards for the catch-up deck, most important first."""
    return await _season_json("get_insights", _require_session(request)["email"])


@app.get("/api/kit")
async def api_kit(request: Request):
    """The kit card, checked against their calendar as it is now."""
    return await _season_json("get_kit", _require_session(request)["email"])


@app.get("/api/calendar/changes")
async def api_calendar_changes(request: Request, week: str = ""):
    """Where the plan and the training in their calendar have drifted apart, or with
    week=next, what next week is missing."""
    session = _require_session(request)
    import asyncio
    import calendar_store
    import calendar_sync
    try:
        return JSONResponse(await asyncio.to_thread(calendar_sync.pending, session["email"], week == "next"))
    except calendar_store.NotConnected:
        raise HTTPException(status_code=409, detail="Google Calendar isn't connected. Sign out and back in to connect it.")
    except Exception as exc:
        LOGGER.warning("Calendar changes unavailable: %s", exc)
        raise HTTPException(status_code=502, detail="Couldn't check your calendar. Try again later.")


@app.post("/api/calendar/changes")
async def api_calendar_changes_answer(request: Request):
    """Make the changes they confirmed, and don't ask again about the ones they didn't."""
    session = _require_session(request)
    import asyncio
    import re as _re
    import calendar_store
    import calendar_sync
    body = await request.json()
    accept, leave = body.get("accept") or {}, body.get("leave") or []
    if not isinstance(accept, dict) or not isinstance(leave, list) or len(accept) + len(leave) > 60 \
            or any(t and not _re.fullmatch(r"([01]\d|2[0-3]):[0-5]\d", str(t)) for t in accept.values()):
        raise HTTPException(status_code=400, detail="Check the times and try again.")
    if session["email"] in _actions_running:
        raise HTTPException(status_code=409, detail="Already on it. Give it a moment.")
    _actions_running.add(session["email"])
    try:
        if not accept:
            await asyncio.to_thread(calendar_sync.dismiss, [str(i)[:16] for i in leave])
            return JSONResponse({"changed": 0, "failed": 0})
        return JSONResponse(await asyncio.to_thread(calendar_sync.apply, session["email"], accept, [str(i) for i in leave], body.get("week") == "next"))
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except calendar_store.NotConnected:
        raise HTTPException(status_code=409, detail="Google Calendar isn't connected. Sign out and back in to connect it.")
    except Exception as exc:
        LOGGER.exception("Calendar changes failed: %s", exc)
        raise HTTPException(status_code=502, detail="Couldn't update your calendar. Try again.")
    finally:
        _actions_running.discard(session["email"])


async def _season_json(fn_name: str, *args) -> JSONResponse:
    import asyncio
    import season_data
    try:
        return JSONResponse(await asyncio.to_thread(getattr(season_data, fn_name), *args))
    except Exception as exc:
        LOGGER.exception("%s error: %s", fn_name, exc)
        return JSONResponse({"error": "Couldn't load your data. Try again in a minute."}, status_code=500)


@app.get("/api/today")
async def api_today(request: Request):
    _require_session(request)
    return await _season_json("get_today")


@app.get("/api/next")
async def api_next(request: Request):
    """Everything in /api/today plus what to do right now, for the top of Goals."""
    return await _season_json("get_next", _require_session(request)["email"])


@app.get("/api/injuries")
async def api_injuries(request: Request):
    _require_session(request)
    return await _season_json("get_injuries")


@app.post("/api/injuries")
async def api_injuries_update(request: Request):
    """One tap on an injury card: {do, id, ...}, see injuries.act. do=new starts tracking one,
    do=plan puts rehab or strength in the plan and calendar, do=session_* changes one of those.
    Answers with the whole list, so the page can redraw from it, and what to say in "said"."""
    session, said = _require_session(request), ""
    import asyncio
    import garmin_send
    import season_data
    body = await request.json()
    try:
        if body.get("do") == "new":
            change = {k: body.get(k) or "" for k in ("area", "side", "what", "note", "started", "avoid")}
            await asyncio.to_thread(season_data.save_injury, {**change, "pain": int(body.get("pain") or -1), "status": "active"})
        elif body.get("do") == "plan":
            said = await asyncio.to_thread(season_data.plan_for_injury, session["email"], body)
        elif body.get("do") in ("session_done", "session_undo", "session_remove", "session_calendar"):
            said = await asyncio.to_thread(season_data.act_on_session, session["email"], body["do"], body)
        else:
            await asyncio.to_thread(season_data.act_on_injury, str(body.get("do")), body)
    except (AttributeError, TypeError, ValueError) as exc:
        ours = type(exc) is ValueError and "literal" not in str(exc) and "isoformat" not in str(exc)
        raise HTTPException(status_code=400, detail=str(exc) if ours else "Check what you entered and try again.")
    except Exception as exc:
        LOGGER.exception("Injury save failed: %s", exc)
        raise HTTPException(status_code=503, detail="Couldn't save. Nothing was changed.")
    await asyncio.to_thread(garmin_send.ask)  # it can change today's session
    return await _season_json("get_injuries", said)


@app.post("/api/week")
async def api_week(request: Request):
    """The planning page: a week as it would be with these changes. With save, make them
    and note the week as planned."""
    session = _require_session(request)
    import asyncio
    import season_data
    body = await request.json()
    which, changes = body.get("week"), body.get("changes") or []
    if which not in ("this", "next") or not isinstance(changes, list) or len(changes) > 30 or any(
            not isinstance(c, dict) or c.get("action") not in ("commute", "no_commute", "event", "reset") for c in changes):
        raise HTTPException(status_code=400, detail="That didn't make sense. Reload the page and try again.")
    changes = [{k: str(c[k])[:80] for k in ("action", "date", "event", "title") if c.get(k)} for c in changes]
    if not body.get("save"):
        try:
            return JSONResponse(await asyncio.to_thread(season_data.get_week_setup, which, changes))
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc))
        except Exception as exc:
            LOGGER.exception("Week setup failed: %s", exc)
            raise HTTPException(status_code=500, detail="Couldn't load your week. Try again in a minute.")
    if session["email"] in _actions_running:
        raise HTTPException(status_code=409, detail="Already on it. Give it a moment.")
    _actions_running.add(session["email"])
    try:
        await asyncio.to_thread(season_data.save_week_setup, which, changes, str(body.get("base") or ""))
        import garmin_send
        await asyncio.to_thread(garmin_send.ask)
        return JSONResponse(await asyncio.to_thread(season_data.get_week_setup, which, []))
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except Exception as exc:
        LOGGER.exception("Week save failed: %s", exc)
        raise HTTPException(status_code=503, detail="Couldn't save that. Try again.")
    finally:
        _actions_running.discard(session["email"])


@app.get("/api/season")
async def api_season(request: Request):
    _require_session(request)
    return await _season_json("get_season")


@app.get("/api/running")
async def api_running(request: Request):
    _require_session(request)
    return await _season_json("get_running")


@app.get("/api/strength")
async def api_strength(request: Request):
    _require_session(request)
    return await _season_json("get_strength")


@app.get("/api/mind")
async def api_mind(request: Request):
    _require_session(request)
    return await _season_json("get_mind")


@app.get("/race", response_class=HTMLResponse)
async def race_page(request: Request):
    return _season_page(request, "race.html")


@app.get("/review", response_class=HTMLResponse)
async def review_page(request: Request):
    return _season_page(request, "review.html")


@app.get("/api/review")
async def api_review(request: Request, week: str = ""):
    _require_session(request)
    from datetime import date
    if week:
        try:
            date.fromisoformat(week)
        except ValueError:
            raise HTTPException(status_code=400, detail="That isn't a date.")
    return await _season_json("get_review", week)


@app.get("/api/patterns")
async def api_patterns(request: Request):
    _require_session(request)
    return await _season_json("get_patterns")


@app.get("/achievements", response_class=HTMLResponse)
async def achievements_page(request: Request):
    return _season_page(request, "achievements.html")


@app.get("/api/achievements")
async def api_achievements(request: Request):
    _require_session(request)
    return await _season_json("get_achievements")


async def _season_update(mutate) -> None:
    import asyncio
    import season_store
    try:
        await asyncio.to_thread(season_store.update, mutate)
    except Exception as exc:
        LOGGER.exception("Season save failed: %s", exc)
        raise HTTPException(status_code=503, detail="Couldn't save. Nothing was changed.")


@app.post("/api/body")
async def api_body_check(request: Request):
    """Save today's body check. Submitting again replaces the day's entry."""
    _require_session(request)
    import duathlon
    import injuries
    import season_data
    body = await request.json()
    try:
        legs = int(body["legs"])
        niggles = [{"area": str(n["area"]), "pain": int(n["pain"]), "injury": str(n.get("injury") or "")} for n in body.get("niggles") or []]
    except (KeyError, TypeError, ValueError):
        raise HTTPException(status_code=400, detail="Pick how your legs feel.")
    if not 1 <= legs <= 5 or any(
        n["area"] not in duathlon.BODY_AREAS or not (0 if n["injury"] else 1) <= n["pain"] <= 10 for n in niggles
    ):
        raise HTTPException(status_code=400, detail="Pain is 1 to 10 and needs a body area.")
    today = season_data.today_local()

    def mutate(data: dict) -> None:
        d_log = [{"area": n["area"], "pain": n["pain"]} for n in niggles if n["pain"]]
        data["body_log"][today.isoformat()] = {"legs": legs, "ill": bool(body.get("ill")), "niggles": d_log, "note": str(body.get("note") or "")[:500]}
        for n in niggles:  # a score for a tracked injury is its latest score
            hurt = [i for i in injuries.active(data.get("injuries") or []) if (i["id"] == n["injury"] if n["injury"] else i["area"] == n["area"])]
            if len(hurt) == 1:
                injuries.read(hurt[0], n["pain"], "", today)
    await _season_update(mutate)
    import asyncio
    import garmin_send
    await asyncio.to_thread(garmin_send.ask)  # sore legs change today's session
    return JSONResponse({"ok": True})


def _clean_race(body: dict) -> dict:
    from datetime import date, time
    try:
        race = {
            "id": str(body.get("id") or uuid4()),
            "name": str(body["name"]).strip()[:120],
            "date": date.fromisoformat(str(body["date"])).isoformat(),
            "priority": str(body.get("priority") or "B").upper(),
            "location": str(body.get("location") or "").strip()[:120],
            "notes": str(body.get("notes") or "").strip()[:1000],
            **{k: float(body[k]) for k in ("run1_km", "bike_km", "run2_km")},
            "start": time.fromisoformat(str(body["start"])).strftime("%H:%M") if body.get("start") else "",
        }
    except (KeyError, TypeError, ValueError):
        raise HTTPException(status_code=400, detail="A race needs a name, a date and three distances.")
    if not race["name"] or race["priority"] not in ("A", "B", "C"):
        raise HTTPException(status_code=400, detail="A race needs a name and a priority of A, B or C.")
    km = [race[k] for k in ("run1_km", "bike_km", "run2_km")]
    if not all(0 <= x <= 300 for x in km) or not any(km):
        raise HTTPException(status_code=400, detail="Give at least one distance, up to 300 km. Use 0 for a leg it doesn't have.")
    return race


@app.post("/api/season/race")
async def api_race_save(request: Request):
    """Add a race, or update it when an existing id is sent."""
    _require_session(request)
    race = _clean_race(await request.json())

    def mutate(d):
        old = next((r for r in d["races"] if r["id"] == race["id"]), {})
        d["races"] = [r for r in d["races"] if r["id"] != race["id"]] + [{**old, **race}]
    await _season_update(mutate)
    return JSONResponse({"ok": True, "id": race["id"]})


@app.delete("/api/season/race/{race_id}")
async def api_race_delete(request: Request, race_id: str):
    _require_session(request)
    await _season_update(lambda d: d.__setitem__("races", [r for r in d["races"] if r["id"] != race_id]))
    return JSONResponse({"ok": True})


# ---------------------------------------------------------------------------
# Check-in helpers
# ---------------------------------------------------------------------------

_MOOD_SCORE = {"Terrible": 1, "Bad": 2, "Fine": 3, "Good": 4, "Great!": 5}


def _sheets_service():
    from googleapiclient.discovery import build
    from google.auth import default as _gauth
    creds, _ = _gauth(scopes=["https://www.googleapis.com/auth/spreadsheets"])
    return build("sheets", "v4", credentials=creds)


def _append_to_sheet(sheet_id: str, values: list) -> None:
    if not sheet_id:
        LOGGER.warning("Sheet ID not configured — skipping Sheets write")
        return
    try:
        svc = _sheets_service()
        svc.spreadsheets().values().append(
            spreadsheetId=sheet_id,
            range="Form Responses!A:M",
            valueInputOption="RAW",
            insertDataOption="INSERT_ROWS",
            body={"values": [values]},
        ).execute()
    except Exception as exc:
        LOGGER.error("Sheets append failed: %s", exc)


def _bq_insert_checkin(table_id: str, row: dict) -> None:
    from google.cloud import bigquery
    client = bigquery.Client(project=PROJECT_ID)
    errors = client.insert_rows_json(f"{PROJECT_ID}.garmin.{table_id}", [row])
    if errors:
        LOGGER.error("BQ insert errors for %s: %s", table_id, errors)
        raise HTTPException(status_code=503, detail="Couldn't save your check-in. Try again.")


# ---------------------------------------------------------------------------
# Check-in API routes
# ---------------------------------------------------------------------------

@app.get("/api/checkin/today")
async def api_checkin_today(request: Request):
    """Return whether morning and/or evening check-in has been submitted today."""
    _require_session(request)
    from google.cloud import bigquery
    import season_data
    today = season_data.today_local().isoformat()
    client = bigquery.Client(project=PROJECT_ID)
    result = {"morning": False, "evening": False, "priority": "", "date": today}
    try:
        for kind, table in [("morning", "morning_checkin"), ("evening", "evening_checkin")]:
            sql = f"""
            SELECT {"priority" if kind == "morning" else "'' AS priority"}
            FROM `{PROJECT_ID}.garmin.{table}`
            WHERE date = '{today}' AND source = 'app' ORDER BY submitted_at DESC LIMIT 1
            """
            rows = list(client.query(sql).result())
            result[kind] = bool(rows)
            if rows and kind == "morning":
                result["priority"] = rows[0].priority or ""
    except Exception as exc:
        LOGGER.warning("checkin/today BQ error (table may not exist yet): %s", exc)
    return JSONResponse(result)


@app.post("/api/checkin/morning")
async def api_checkin_morning(request: Request):
    _require_session(request)
    from datetime import datetime, timezone
    import season_data
    body = await request.json()
    now = datetime.now(timezone.utc)
    sub_id = str(uuid4())
    feeling = body.get("feeling", "")
    row = {
        "date": season_data.today_local().isoformat(),
        "submitted_at": now.isoformat(),
        "feeling": feeling,
        "mood_score": _MOOD_SCORE.get(feeling),
        "working_out": bool(body.get("working_out")),
        "stretching": bool(body.get("stretching")),
        "drinks_tonight": bool(body.get("drinks_tonight")),
        "notes": body.get("notes", "") or "",
        "priority": body.get("priority", "") or "",
        "fill_in_blank": body.get("fill_in_blank", "") or "",
        "source": "app",
        "submission_id": sub_id,
    }
    _bq_insert_checkin("morning_checkin", row)
    _append_to_sheet(MORNING_SHEET_ID, [
        now.strftime("%Y-%m-%d %H:%M:%S"), "",
        feeling,
        "YES" if row["working_out"] else "NO",
        "YES" if row["stretching"] else "NO",
        "YES" if row["drinks_tonight"] else "NO",
        row["notes"], row["priority"], row["fill_in_blank"],
        "", sub_id,
    ])
    import bq_cache
    bq_cache.clear()
    return JSONResponse({"ok": True, "submission_id": sub_id})


@app.post("/api/checkin/evening")
async def api_checkin_evening(request: Request):
    _require_session(request)
    from datetime import datetime, timezone
    import season_data
    body = await request.json()
    now = datetime.now(timezone.utc)
    sub_id = str(uuid4())
    feeling = body.get("feeling", "")
    row = {
        "date": season_data.today_local().isoformat(),
        "submitted_at": now.isoformat(),
        "did_workout": bool(body.get("did_workout")),
        "alcohol_drinks": float(body.get("alcohol_drinks", 0) or 0),
        "tracked_eating": bool(body.get("tracked_eating")),
        "feeling": feeling,
        "mood_score": _MOOD_SCORE.get(feeling),
        "worked_late": bool(body.get("worked_late")),
        "notes": body.get("notes", "") or "",
        "gratitude": body.get("gratitude", "") or "",
        "chocolate": body.get("chocolate", "None") or "None",
        "source": "app",
        "submission_id": sub_id,
    }
    _bq_insert_checkin("evening_checkin", row)
    _append_to_sheet(EVENING_SHEET_ID, [
        now.strftime("%Y-%m-%d %H:%M:%S"), "",
        "YES" if row["did_workout"] else "NO",
        row["alcohol_drinks"],
        "YES" if row["tracked_eating"] else "NO",
        feeling,
        "YES" if row["worked_late"] else "NO",
        row["notes"], row["gratitude"], row["chocolate"],
        "", sub_id,
    ])
    import bq_cache
    bq_cache.clear()
    return JSONResponse({"ok": True, "submission_id": sub_id})


# ---------------------------------------------------------------------------
# Calorie tracking routes
# ---------------------------------------------------------------------------

@app.get("/calories", response_class=HTMLResponse)
async def calories_page(request: Request):
    session = _get_session(request)
    if not session:
        return RedirectResponse("/login")
    return templates.TemplateResponse(request, "calories.html", {"email": session["email"]})


@app.get("/api/calories")
async def api_calories(request: Request, days: int = 35):
    """Return Garmin calorie burn + food eaten for the last N days."""
    _require_session(request)
    import season_data
    from google.cloud import bigquery

    client = bigquery.Client(project=PROJECT_ID)

    def _build_sql(goal_expr: str) -> str:
        # Outer join: Garmin stats (burn) + our calorie entries (eaten)
        return f"""
        WITH garmin AS (
          SELECT date, cals_total AS calories_burned, cals_active AS calories_active, {goal_expr} AS calories_goal
          FROM `{PROJECT_ID}.garmin.garmin_stats`
          WHERE date >= FORMAT_DATE('%Y-%m-%d', DATE_SUB(CURRENT_DATE(), INTERVAL {days} DAY))
          QUALIFY ROW_NUMBER() OVER (PARTITION BY date ORDER BY run_date DESC, timestamp DESC) = 1
        ),
        eaten AS (
          SELECT date, calories_eaten, sugar_g, protein_g, notes, from_garmin, logged
          FROM {season_data.food_days()}
          WHERE date >= FORMAT_DATE('%Y-%m-%d', DATE_SUB(CURRENT_DATE(), INTERVAL {days} DAY))
        )
        SELECT
          COALESCE(g.date, e.date) AS date,
          g.calories_burned,
          g.calories_active,
          g.calories_goal,
          e.calories_eaten,
          e.sugar_g,
          e.protein_g,
          e.notes,
          e.from_garmin,
          e.logged,
          CASE WHEN g.calories_burned IS NOT NULL AND e.calories_eaten IS NOT NULL
               THEN g.calories_burned - e.calories_eaten ELSE NULL END AS net_calories
        FROM garmin g
        FULL OUTER JOIN eaten e ON g.date = e.date
        ORDER BY date
        """

    try:
        rows = list(client.query(_build_sql("cals_goal")).result())
    except Exception as exc:
        # cals_goal is added to garmin_stats via BigQuery's ALLOW_FIELD_ADDITION the next
        # time the pipeline writes a row with that field — until the pipeline has run at
        # least once after this column was introduced, the column may not exist yet.
        # Fall back to NULL for it rather than 500ing the whole page.
        if "Unrecognized name: cals_goal" in str(exc):
            LOGGER.warning("garmin_stats.cals_goal not present yet — falling back to NULL: %s", exc)
            try:
                rows = list(client.query(_build_sql("CAST(NULL AS INT64)")).result())
            except Exception as exc2:
                LOGGER.exception("Calories BQ error (fallback): %s", exc2)
                return JSONResponse({"error": str(exc2)}, status_code=500)
        else:
            LOGGER.exception("Calories BQ error: %s", exc)
            return JSONResponse({"error": str(exc)}, status_code=500)

    data = {
        "dates": [],
        "calories_burned": [],
        "calories_active": [],
        "calories_goal": [],
        "calories_eaten": [],
        "sugar_g": [],
        "protein_g": [],
        "net_calories": [],
        "notes": [],
        "from_garmin": [],
        "part_logged": [],
    }
    for row in rows:
        data["from_garmin"].append(bool(row["from_garmin"]))
        data["part_logged"].append(row["calories_eaten"] is not None and not row["logged"])
        data["dates"].append(str(row["date"]))
        data["calories_burned"].append(int(row["calories_burned"]) if row["calories_burned"] else None)
        data["calories_active"].append(int(row["calories_active"]) if row["calories_active"] else None)
        data["calories_goal"].append(int(row["calories_goal"]) if row["calories_goal"] else None)
        data["calories_eaten"].append(int(row["calories_eaten"]) if row["calories_eaten"] else None)
        data["sugar_g"].append(float(row["sugar_g"]) if row["sugar_g"] is not None else None)
        data["protein_g"].append(float(row["protein_g"]) if row["protein_g"] is not None else None)
        data["net_calories"].append(int(row["net_calories"]) if row["net_calories"] else None)
        data["notes"].append(row["notes"] or "")

    return JSONResponse(data)


def _food_day(value) -> str:
    import season_data
    from datetime import date, timedelta
    today = season_data.today_local()
    try:
        d = date.fromisoformat(str(value))
    except ValueError:
        raise HTTPException(status_code=400, detail="Pick a day.")
    if not today - timedelta(days=90) <= d <= today:
        raise HTTPException(status_code=400, detail="You can log the last 90 days.")
    return d.isoformat()


@app.get("/api/food")
async def api_food(request: Request, day: str):
    """That day's meals, and the ones worth offering again."""
    session, day = _require_session(request), _food_day(day)
    import asyncio
    import food_log
    import season_data
    try:
        meals, past = await asyncio.gather(asyncio.to_thread(food_log.meals, session["email"], day),
                                           asyncio.to_thread(food_log.recent, session["email"], season_data.today_local()))
        both = await asyncio.to_thread(food_log.both, session["email"], season_data.today_local())
    except Exception as exc:
        LOGGER.exception("Meals read error: %s", exc)
        raise HTTPException(status_code=500, detail="Couldn't load your meals. Try again.")
    return JSONResponse({"meals": meals, "usuals": food_log.usuals(past, season_data.now_local()), "both": both})


@app.post("/api/food/estimate")
async def api_food_estimate(request: Request, words: str = Form(""), draft: str = Form(""), photos: list[UploadFile] = File(default=[])):
    """Work out a meal from photos and words. Nothing is saved, photos included."""
    session = _require_session(request)
    import asyncio
    import json
    import chat_photos
    import food_ai
    import food_log
    import season_data
    import skin_image
    words, draft = words.strip()[:600], draft[:8000]
    if not words and not photos:
        raise HTTPException(status_code=400, detail="Add a photo or say what you ate.")
    pics = []
    for p in photos[:food_ai.MAX_PHOTOS]:
        raw = await p.read(chat_photos.MAX_BYTES + 1)
        if len(raw) > chat_photos.MAX_BYTES:
            raise HTTPException(status_code=413, detail="That photo is too big. 15 MB is the most.")
        try:
            pics.append((await asyncio.to_thread(skin_image.process_upload, raw))[0])
        except ValueError:
            raise HTTPException(status_code=400, detail="That doesn't look like a photo.")
    try:
        before = json.loads(draft) if draft else None
    except ValueError:
        before = None
    try:
        past = await asyncio.to_thread(food_log.recent, session["email"], season_data.today_local())
        found = await asyncio.to_thread(food_ai.estimate, words, pics, food_log.usuals(past, season_data.now_local(), 15), before)
    except Exception as exc:
        LOGGER.exception("Food estimate error: %s", exc)
        raise HTTPException(status_code=502, detail="Couldn't work that out just now. Try again, or enter the numbers yourself.")
    return JSONResponse(found)


@app.post("/api/food/meal")
async def api_food_meal(request: Request):
    """Add a meal to a day, change one (same id), remove one ({"remove": id}), or say
    whether MyFitnessPal's total that day is other food ({"mfp": true}) or the same."""
    session = _require_session(request)
    import asyncio
    import food_log
    import season_data
    body = await request.json()
    day = _food_day(body.get("day"))
    try:
        if body.get("remove"):
            now = await asyncio.to_thread(food_log.remove, session["email"], day, str(body["remove"]))
        elif "mfp" in body:
            now = await asyncio.to_thread(food_log.settle_mfp, session["email"], day, bool(body["mfp"]))
        else:
            now = await asyncio.to_thread(food_log.save, session["email"], day, body.get("meal") or {})
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        LOGGER.exception("Meal save error: %s", exc)
        raise HTTPException(status_code=500, detail="Couldn't save that. Try again.")
    try:
        both = await asyncio.to_thread(food_log.both, session["email"], season_data.today_local())
    except Exception as exc:  # it's saved, so don't report a failure
        LOGGER.warning("MyFitnessPal check skipped: %s", exc)
        both = []
    return JSONResponse({"meals": now, **food_log.totals(now), "both": both})


@app.post("/api/calories/entry")
async def api_calories_entry(request: Request):
    """Upsert a calorie entry for a given date (one row per day)."""
    session = _require_session(request)

    body = await request.json()
    date_str = body.get("date", "")
    calories_eaten = body.get("calories_eaten")
    sugar_g = body.get("sugar_g")
    protein_g = body.get("protein_g")
    notes = body.get("notes", "") or ""

    if not date_str:
        raise HTTPException(status_code=400, detail="date is required")
    try:
        amounts = [float(v) for v in (calories_eaten, sugar_g, protein_g) if v is not None]
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="Amounts need to be numbers.")
    if calories_eaten is None or any(not 0 <= v <= 15000 for v in amounts):
        raise HTTPException(status_code=400, detail="Check those numbers and try again.")

    import asyncio
    import season_data
    values = {"calories_eaten": int(calories_eaten), "sugar_g": sugar_g, "protein_g": protein_g, "notes": notes}
    try:
        import food_log
        if await asyncio.to_thread(food_log.set_total, session["email"], date_str, int(calories_eaten), protein_g):
            return JSONResponse({"ok": True, "date": date_str, "calories_eaten": calories_eaten})
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        LOGGER.exception("Food total error: %s", exc)
        return JSONResponse({"error": "Couldn't save that. Try again."}, status_code=500)
    try:
        await asyncio.to_thread(season_data.save_food, date_str, {k: v for k, v in values.items() if k in body}, bool(body.get("add")))
    except Exception as exc:
        LOGGER.exception("Calories entry BQ error: %s", exc)
        return JSONResponse({"error": "Couldn't save that. Try again."}, status_code=500)

    return JSONResponse({
        "ok": True, "date": date_str, "calories_eaten": calories_eaten,
        "sugar_g": sugar_g, "protein_g": protein_g,
    })


# ---------------------------------------------------------------------------
# Skin tracking API
#
# Personal mole/skin-tag/wart change-tracking. Deliberately NOT wired into the
# health-coach chat agent's tools — the photo comparison call in skin_compare.py
# is a narrow, one-shot Vertex AI call, kept separate from the chat agent's
# shared session state.
# ---------------------------------------------------------------------------

@app.get("/api/skin/lesions")
async def api_skin_lesions_list(request: Request):
    session = _require_session(request)
    import skin_bq
    try:
        lesions = skin_bq.list_lesions(PROJECT_ID, session["email"])
    except Exception as exc:
        LOGGER.exception("skin lesions list error: %s", exc)
        return JSONResponse({"error": str(exc)}, status_code=500)
    for lesion in lesions:
        if lesion.get("created_at"):
            lesion["created_at"] = lesion["created_at"].isoformat()
    return JSONResponse({"lesions": lesions})


@app.post("/api/skin/lesions")
async def api_skin_lesions_create(request: Request):
    session = _require_session(request)
    body = await request.json()
    nickname = (body.get("nickname") or "").strip()
    region_key = body.get("region_key", "")
    view = body.get("view", "front")
    x_pct = body.get("x_pct")
    y_pct = body.get("y_pct")

    if not nickname:
        raise HTTPException(status_code=400, detail="nickname is required")

    import skin_regions
    default = skin_regions.region_default(region_key)
    if default:
        view = default["view"]
        if x_pct is None:
            x_pct = default["x"]
        if y_pct is None:
            y_pct = default["y"]
    if x_pct is None or y_pct is None:
        raise HTTPException(status_code=400, detail="region_key or x_pct/y_pct is required")

    import skin_bq
    try:
        lesion_id = skin_bq.create_lesion(
            PROJECT_ID, session["email"], nickname, region_key, view, float(x_pct), float(y_pct),
        )
    except Exception as exc:
        LOGGER.exception("skin lesion create error: %s", exc)
        return JSONResponse({"error": str(exc)}, status_code=500)
    return JSONResponse({"lesion_id": lesion_id})


@app.patch("/api/skin/lesions/{lesion_id}")
async def api_skin_lesions_update(request: Request, lesion_id: str):
    session = _require_session(request)
    body = await request.json()
    import skin_bq
    try:
        skin_bq.update_lesion(
            PROJECT_ID, session["email"], lesion_id,
            nickname=body.get("nickname"),
            x_pct=body.get("x_pct"),
            y_pct=body.get("y_pct"),
            archived=body.get("archived"),
        )
    except Exception as exc:
        LOGGER.exception("skin lesion update error: %s", exc)
        return JSONResponse({"error": str(exc)}, status_code=500)
    return JSONResponse({"ok": True})


@app.get("/api/skin/lesions/{lesion_id}/photos")
async def api_skin_photos_list(request: Request, lesion_id: str):
    session = _require_session(request)
    import skin_bq
    try:
        photos = skin_bq.list_photos(PROJECT_ID, session["email"], lesion_id)
    except Exception as exc:
        LOGGER.exception("skin photos list error: %s", exc)
        return JSONResponse({"error": str(exc)}, status_code=500)
    for photo in photos:
        if photo.get("captured_at"):
            photo["captured_at"] = photo["captured_at"].isoformat()
        photo.pop("gcs_path", None)
        photo.pop("thumb_gcs_path", None)
    return JSONResponse({"photos": photos})


@app.post("/api/skin/lesions/{lesion_id}/photos")
async def api_skin_photos_upload(
    request: Request, lesion_id: str, file: UploadFile = File(...), note: str = Form(""),
):
    session = _require_session(request)
    email = session["email"]

    import skin_bq
    try:
        lesion = skin_bq.get_lesion(PROJECT_ID, email, lesion_id)
    except Exception as exc:
        LOGGER.exception("skin lesion lookup error: %s", exc)
        return JSONResponse({"error": str(exc)}, status_code=500)
    if not lesion:
        raise HTTPException(status_code=404, detail="Lesion not found")

    raw = await file.read()
    if len(raw) > 15 * 1024 * 1024:
        raise HTTPException(status_code=400, detail="Image too large (max 15MB)")

    import skin_image
    try:
        full_bytes, thumb_bytes, width, height = skin_image.process_upload(raw)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))

    # Compare against the previous photo (if any) before this one is saved.
    # Best-effort: if the lookup fails, just skip the comparison rather than
    # failing the whole upload.
    try:
        prev_photo = skin_bq.latest_photo(PROJECT_ID, email, lesion_id)
    except Exception as exc:
        LOGGER.warning("skin latest_photo lookup failed, skipping comparison: %s", exc)
        prev_photo = None

    import skin_store
    photo_id = str(uuid4())
    try:
        gcs_path, thumb_gcs_path = skin_store.save_photo(email, lesion_id, photo_id, full_bytes, thumb_bytes)
    except Exception as exc:
        LOGGER.exception("skin photo upload error: %s", exc)
        return JSONResponse({"error": str(exc)}, status_code=500)

    ai_notes = None
    if prev_photo:
        prev_bytes = skin_store.load_photo_bytes(prev_photo["gcs_path"])
        if prev_bytes:
            import skin_compare
            ai_notes = skin_compare.compare_photos(prev_bytes, full_bytes)

    try:
        skin_bq.add_photo(
            PROJECT_ID, email, lesion_id, photo_id, gcs_path, thumb_gcs_path,
            note, ai_notes, width, height, len(full_bytes),
        )
    except Exception as exc:
        LOGGER.exception("skin photo metadata save error: %s", exc)
        return JSONResponse({"error": str(exc)}, status_code=500)

    return JSONResponse({
        "photo_id": photo_id, "note": note, "ai_notes": ai_notes,
        "width": width, "height": height,
    })


@app.get("/api/skin/photo/{photo_id}")
async def api_skin_photo_bytes(request: Request, photo_id: str, thumb: bool = False):
    session = _require_session(request)
    import skin_bq
    try:
        photo = skin_bq.get_photo(PROJECT_ID, session["email"], photo_id)
    except Exception as exc:
        LOGGER.exception("skin photo lookup error: %s", exc)
        raise HTTPException(status_code=404, detail="Photo not found")
    if not photo:
        raise HTTPException(status_code=404, detail="Photo not found")

    import skin_store
    path = photo["thumb_gcs_path"] if thumb else photo["gcs_path"]
    data = skin_store.load_photo_bytes(path)
    if data is None:
        raise HTTPException(status_code=404, detail="Photo bytes not found")
    return Response(content=data, media_type="image/jpeg")


@app.get("/api/analytics/health")
async def api_health_analytics(request: Request, days: int = 180):
    _require_session(request)
    from google.cloud import bigquery

    client = bigquery.Client(project=PROJECT_ID)
    sql = f"""
    SELECT date, weight_lbs, body_fat_pct, muscle_mass_lbs,
           sleep_total_hr, sleep_deep_hr, sleep_rem_hr, sleep_light_hr, sleep_score,
           rhr, hrv_avg, avg_stress, body_battery, body_battery_high, body_battery_low,
           vo2_max, steps, step_goal, cals_total,
           hydration_ml, hydration_goal_ml, bb_change_overnight,
           overnight_hr_avg, overnight_hr_min, overnight_hr_max, overnight_stress_avg,
           nap_bb_gain, nap_count
    FROM `{PROJECT_ID}.garmin.garmin_stats`
    WHERE date >= FORMAT_DATE('%Y-%m-%d', DATE_SUB(CURRENT_DATE(), INTERVAL {days} DAY))
    QUALIFY ROW_NUMBER() OVER (PARTITION BY date ORDER BY
        CASE WHEN rhr IS NOT NULL OR weight_lbs IS NOT NULL OR steps IS NOT NULL THEN 0 ELSE 1 END,
        run_date DESC, timestamp DESC) = 1
    ORDER BY date
    """
    try:
        import bq_cache
        attempt_sql = sql
        for _ in range(12):
            try:
                rows = bq_cache.query(client, attempt_sql)
                break
            except Exception as exc:
                patched = bq_cache.patch_missing_column(attempt_sql, exc)
                if not patched:
                    raise
                LOGGER.warning("garmin_stats column not backfilled yet, using NULL: %s", exc)
                attempt_sql = patched
        else:
            raise RuntimeError("too many unrecognized columns in health analytics query")
    except Exception as exc:
        LOGGER.exception("Health analytics BQ error: %s", exc)
        return JSONResponse({"error": str(exc)}, status_code=500)

    _LBS_TO_KG = 1 / 2.20462
    fields = [
        "weight_lbs", "body_fat_pct", "muscle_mass_lbs",
        "sleep_total_hr", "sleep_deep_hr", "sleep_rem_hr", "sleep_light_hr", "sleep_score",
        "rhr", "hrv_avg", "avg_stress", "body_battery", "body_battery_high", "body_battery_low",
        "vo2_max", "steps", "step_goal", "cals_total",
        "hydration_ml", "hydration_goal_ml", "bb_change_overnight",
        "overnight_hr_avg", "overnight_hr_min", "overnight_hr_max", "overnight_stress_avg",
        "nap_bb_gain", "nap_count",
    ]
    data: dict = {"dates": []}
    for f in fields:
        # Expose weight/muscle in kg
        key = f.replace("_lbs", "_kg")
        data[key] = []

    for row in rows:
        data["dates"].append(str(row["date"]))
        for f in fields:
            key = f.replace("_lbs", "_kg")
            v = row[f]
            if v is not None:
                fv = float(v)
                # Convert lbs → kg
                if f.endswith("_lbs"):
                    fv = round(fv * _LBS_TO_KG, 1)
                data[key].append(fv)
            else:
                data[key].append(None)

    # Latest non-null value for each field (for stat cards)
    latest: dict = {}
    remaining = set(fields)
    for row in reversed(rows):
        for f in list(remaining):
            if row[f] is not None:
                key = f.replace("_lbs", "_kg")
                fv = float(row[f])
                if f.endswith("_lbs"):
                    fv = round(fv * _LBS_TO_KG, 1)
                latest[key] = fv
                remaining.discard(f)
        if not remaining:
            break
    data["latest"] = latest
    return JSONResponse(data)


@app.get("/api/analytics/checkin")
async def api_checkin_analytics(request: Request, days: int = 180):
    _require_session(request)
    import asyncio
    from google.cloud import bigquery

    client = bigquery.Client(project=PROJECT_ID)

    mood_sql = f"""
    WITH morning AS (
        SELECT date, ROUND(AVG(CAST(mood_score AS FLOAT64)), 1) AS morning_mood
        FROM `{PROJECT_ID}.garmin.morning_checkin`
        WHERE date >= FORMAT_DATE('%Y-%m-%d', DATE_SUB(CURRENT_DATE(), INTERVAL {days} DAY))
        GROUP BY date
    ),
    evening AS (
        SELECT date, ROUND(AVG(CAST(mood_score AS FLOAT64)), 1) AS evening_mood
        FROM `{PROJECT_ID}.garmin.evening_checkin`
        WHERE date >= FORMAT_DATE('%Y-%m-%d', DATE_SUB(CURRENT_DATE(), INTERVAL {days} DAY))
        GROUP BY date
    ),
    all_dates AS (
        SELECT date FROM morning
        UNION DISTINCT
        SELECT date FROM evening
    )
    SELECT a.date, m.morning_mood, e.evening_mood
    FROM all_dates a
    LEFT JOIN morning m USING (date)
    LEFT JOIN evening e USING (date)
    ORDER BY date
    """

    completion_sql = f"""
    WITH wk_m AS (
        SELECT FORMAT_DATE('%Y-%m-%d', DATE_TRUNC(CAST(date AS DATE), WEEK(MONDAY))) AS week_start,
               COUNT(DISTINCT date) AS morning_days
        FROM `{PROJECT_ID}.garmin.morning_checkin`
        WHERE date >= FORMAT_DATE('%Y-%m-%d', DATE_SUB(CURRENT_DATE(), INTERVAL {days} DAY))
        GROUP BY week_start
    ),
    wk_e AS (
        SELECT FORMAT_DATE('%Y-%m-%d', DATE_TRUNC(CAST(date AS DATE), WEEK(MONDAY))) AS week_start,
               COUNT(DISTINCT date) AS evening_days
        FROM `{PROJECT_ID}.garmin.evening_checkin`
        WHERE date >= FORMAT_DATE('%Y-%m-%d', DATE_SUB(CURRENT_DATE(), INTERVAL {days} DAY))
        GROUP BY week_start
    ),
    all_weeks AS (
        SELECT week_start FROM wk_m UNION DISTINCT SELECT week_start FROM wk_e
    )
    SELECT a.week_start,
           COALESCE(m.morning_days, 0) AS morning_days,
           COALESCE(e.evening_days, 0) AS evening_days
    FROM all_weeks a
    LEFT JOIN wk_m m USING (week_start)
    LEFT JOIN wk_e e USING (week_start)
    ORDER BY week_start
    """

    sleep_sql = f"""
    SELECT date, sleep_score
    FROM `{PROJECT_ID}.garmin.garmin_stats`
    WHERE date >= FORMAT_DATE('%Y-%m-%d', DATE_SUB(CURRENT_DATE(), INTERVAL {days} DAY))
      AND sleep_score IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (PARTITION BY date ORDER BY run_date DESC, timestamp DESC) = 1
    ORDER BY date
    """

    try:
        import bq_cache
        mood_rows, completion_rows, sleep_rows = await asyncio.gather(
            asyncio.to_thread(bq_cache.query, client, mood_sql),
            asyncio.to_thread(bq_cache.query, client, completion_sql),
            asyncio.to_thread(bq_cache.query, client, sleep_sql),
        )
    except Exception as exc:
        LOGGER.exception("Checkin analytics BQ error: %s", exc)
        return JSONResponse({"error": str(exc)}, status_code=500)

    return JSONResponse({
        "dates": [str(r["date"]) for r in mood_rows],
        "morning_mood": [float(r["morning_mood"]) if r["morning_mood"] is not None else None for r in mood_rows],
        "evening_mood": [float(r["evening_mood"]) if r["evening_mood"] is not None else None for r in mood_rows],
        "weekly_completion": [
            {"week_start": str(r["week_start"]), "morning_days": int(r["morning_days"]), "evening_days": int(r["evening_days"])}
            for r in completion_rows
        ],
        "sleep_dates": [str(r["date"]) for r in sleep_rows],
        "sleep_scores": [int(r["sleep_score"]) for r in sleep_rows],
    })


@app.get("/api/analytics/training")
async def api_training_analytics(request: Request, days: int = 180):
    _require_session(request)
    from google.cloud import bigquery
    from collections import Counter
    from datetime import timedelta

    client = bigquery.Client(project=PROJECT_ID)

    stats_sql = f"""
    SELECT date, atl, ctl, tsb
    FROM `{PROJECT_ID}.garmin.garmin_stats`
    WHERE date >= FORMAT_DATE('%Y-%m-%d', DATE_SUB(CURRENT_DATE(), INTERVAL {days} DAY))
    QUALIFY ROW_NUMBER() OVER (PARTITION BY date ORDER BY
        CASE WHEN atl IS NOT NULL OR ctl IS NOT NULL THEN 0 ELSE 1 END,
        run_date DESC, timestamp DESC) = 1
    ORDER BY date
    """
    acts_sql = f"""
    SELECT date, activity_type, title, tss, duration_s, distance_m,
           normalized_power_w, ftp_watts, avg_hr,
           hr_zone_1_secs, hr_zone_2_secs, hr_zone_3_secs, hr_zone_4_secs, hr_zone_5_secs,
           power_zone_1_secs, power_zone_2_secs, power_zone_3_secs, power_zone_4_secs, power_zone_5_secs
    FROM `{PROJECT_ID}.garmin.garmin_activities`
    WHERE date >= FORMAT_DATE('%Y-%m-%d', DATE_SUB(CURRENT_DATE(), INTERVAL {days} DAY))
    QUALIFY ROW_NUMBER() OVER (PARTITION BY activity_id ORDER BY run_date DESC) = 1
    ORDER BY date
    """
    try:
        import bq_cache
        stats_rows = bq_cache.query(client, stats_sql)
        act_rows = bq_cache.query(client, acts_sql)
    except Exception as exc:
        LOGGER.exception("Training analytics BQ error: %s", exc)
        return JSONResponse({"error": str(exc)}, status_code=500)

    pmc = {
        "dates": [str(r["date"]) for r in stats_rows],
        "atl": [float(r["atl"]) if r["atl"] is not None else None for r in stats_rows],
        "ctl": [float(r["ctl"]) if r["ctl"] is not None else None for r in stats_rows],
        "tsb": [float(r["tsb"]) if r["tsb"] is not None else None for r in stats_rows],
    }

    cycling_types = {
        "cycling", "road_cycling", "road_biking", "gravel_cycling", "mountain_biking",
        "indoor_cycling", "virtual_ride", "spinning",
    }

    activities = []
    hr_zones = [0.0] * 5
    power_zones = [0.0] * 5
    type_counts: Counter = Counter()
    ftp_by_date: dict = {}
    weekly: dict = {}

    for r in act_rows:
        d_str = str(r["date"])
        atype = (r["activity_type"] or "unknown").lower()
        type_counts[atype] += 1

        activities.append({
            "date": d_str,
            "activity_type": atype,
            "title": r["title"] or "",
            "tss": float(r["tss"]) if r["tss"] is not None else None,
            "duration_s": float(r["duration_s"]) if r["duration_s"] is not None else None,
            "distance_m": float(r["distance_m"]) if r["distance_m"] is not None else None,
            "normalized_power_w": float(r["normalized_power_w"]) if r["normalized_power_w"] is not None else None,
            "ftp_watts": float(r["ftp_watts"]) if r["ftp_watts"] is not None else None,
            "avg_hr": float(r["avg_hr"]) if r["avg_hr"] is not None else None,
        })

        for i, col in enumerate(["hr_zone_1_secs", "hr_zone_2_secs", "hr_zone_3_secs", "hr_zone_4_secs", "hr_zone_5_secs"]):
            v = r[col]
            if v is not None:
                hr_zones[i] += float(v)

        if atype in cycling_types:
            for i, col in enumerate(["power_zone_1_secs", "power_zone_2_secs", "power_zone_3_secs", "power_zone_4_secs", "power_zone_5_secs"]):
                v = r[col]
                if v is not None:
                    power_zones[i] += float(v)

        if r["ftp_watts"] is not None:
            ftp_by_date[d_str] = float(r["ftp_watts"])

        from datetime import date as _date
        d_parsed = _date.fromisoformat(d_str[:10])
        week_start = str(d_parsed - timedelta(days=d_parsed.weekday()))
        if week_start not in weekly:
            weekly[week_start] = {"week_start": week_start, "tss": 0.0, "hours": 0.0, "count": 0}
        weekly[week_start]["tss"] += float(r["tss"]) if r["tss"] is not None else 0.0
        weekly[week_start]["hours"] += (float(r["duration_s"]) / 3600.0) if r["duration_s"] is not None else 0.0
        weekly[week_start]["count"] += 1

    ftp_sorted = sorted(ftp_by_date.items())

    return JSONResponse({
        "pmc": pmc,
        "activities": list(reversed(activities)),  # most recent first for the table
        "hr_zones": hr_zones,
        "power_zones": power_zones,
        "activity_type_counts": dict(type_counts),
        "ftp_trend": {
            "dates": [p[0] for p in ftp_sorted],
            "values": [p[1] for p in ftp_sorted],
        },
        "weekly": sorted(weekly.values(), key=lambda x: x["week_start"]),
        "latest_ctl": pmc["ctl"][-1] if pmc["ctl"] else None,
        "latest_atl": pmc["atl"][-1] if pmc["atl"] else None,
        "latest_tsb": pmc["tsb"][-1] if pmc["tsb"] else None,
    })


@app.get("/api/cycling/stats")
async def api_cycling_stats(request: Request, weeks: int = 8):
    """Return cycling-specific activities for the last N weeks."""
    _require_session(request)
    from google.cloud import bigquery
    client = bigquery.Client(project=PROJECT_ID)
    days = weeks * 7

    sql = f"""
    SELECT
      date, title, activity_type,
      duration_s, distance_m, elevation_gain_m,
      avg_speed_mps, avg_power_w, normalized_power_w, best_20m_watts,
      ftp_watts, intensity_factor, tss,
      avg_hr, max_hr, calories, cycling_cadence_rpm,
      hr_zone_1_secs, hr_zone_2_secs, hr_zone_3_secs, hr_zone_4_secs, hr_zone_5_secs,
      power_zone_1_secs, power_zone_2_secs, power_zone_3_secs, power_zone_4_secs, power_zone_5_secs,
      aerobic_te, anaerobic_te, aerobic_decoupling_pct
    FROM `{PROJECT_ID}.garmin.garmin_activities`
    WHERE activity_type IN (
      'cycling','road_cycling','road_biking','gravel_cycling','mountain_biking',
      'indoor_cycling','virtual_ride','spinning'
    )
    AND date >= FORMAT_DATE('%Y-%m-%d', DATE_SUB(CURRENT_DATE(), INTERVAL {days} DAY))
    -- Filter out rows with clearly erroneous power readings (data artifact protection)
    AND (normalized_power_w IS NULL OR normalized_power_w <= 2500)
    AND (avg_power_w IS NULL OR avg_power_w <= 2500)
    QUALIFY ROW_NUMBER() OVER (PARTITION BY activity_id ORDER BY run_date DESC) = 1
    ORDER BY date DESC
    """

    try:
        import bq_cache
        rows = bq_cache.query(client, sql)
    except Exception as exc:
        LOGGER.exception("Cycling stats BQ error: %s", exc)
        return JSONResponse({"error": str(exc)}, status_code=500)

    def _f(v):
        return float(v) if v is not None else None

    activities = [
        {
            "date": str(r["date"]),
            "title": r["title"] or "",
            "activity_type": (r["activity_type"] or "").lower(),
            "duration_s": _f(r["duration_s"]),
            "distance_m": _f(r["distance_m"]),
            "elevation_gain_m": _f(r["elevation_gain_m"]),
            "avg_speed_mps": _f(r["avg_speed_mps"]),
            "avg_power_w": _f(r["avg_power_w"]),
            "normalized_power_w": _f(r["normalized_power_w"]),
            "best_20m_watts": _f(r["best_20m_watts"]),
            "ftp_watts": _f(r["ftp_watts"]),
            "intensity_factor": _f(r["intensity_factor"]),
            "tss": _f(r["tss"]),
            "avg_hr": _f(r["avg_hr"]),
            "max_hr": _f(r["max_hr"]),
            "calories": _f(r["calories"]),
            "cadence": _f(r["cycling_cadence_rpm"]),
            "hr_zones": [_f(r[f"hr_zone_{i}_secs"]) for i in range(1, 6)],
            "power_zones": [_f(r[f"power_zone_{i}_secs"]) for i in range(1, 6)],
            "aerobic_te": _f(r["aerobic_te"]),
            "anaerobic_te": _f(r["anaerobic_te"]),
            "decoupling": _f(r["aerobic_decoupling_pct"]),
        }
        for r in rows
    ]

    profile_ftp = profile_store.load().get("ftp")

    return JSONResponse({"activities": activities, "profile_ftp": profile_ftp})


@app.get("/api/coaching-log")
async def api_coaching_log(request: Request, weeks: int = 52, category: str = ""):
    session = _require_session(request)
    from google.cloud import bigquery
    client = bigquery.Client(project=PROJECT_ID)
    cat_filter = "AND category = @cat" if category else ""
    sql = f"""
        SELECT date, category, content, context
        FROM `{PROJECT_ID}.garmin.coaching_log`
        WHERE email = @email
          AND date >= DATE_SUB(CURRENT_DATE(), INTERVAL {weeks * 7} DAY)
          {cat_filter}
        ORDER BY timestamp DESC LIMIT 100
    """
    params = [bigquery.ScalarQueryParameter("email", "STRING", session["email"])]
    if category:
        params.append(bigquery.ScalarQueryParameter("cat", "STRING", category))
    job_config = bigquery.QueryJobConfig(query_parameters=params)
    try:
        rows = list(client.query(sql, job_config=job_config).result())
    except Exception as exc:
        LOGGER.exception("coaching-log BQ error: %s", exc)
        return JSONResponse({"error": str(exc)}, status_code=500)
    return JSONResponse({"entries": [
        {
            "date": str(r["date"]),
            "category": r["category"],
            "content": r["content"],
            "context": r.get("context") or "",
        }
        for r in rows
    ]})


class _GoalsDataError(Exception):
    pass


async def _compute_goals_data(email: str) -> dict:
    from google.cloud import bigquery
    import season_data
    from datetime import date, timedelta

    client = bigquery.Client(project=PROJECT_ID)
    p = profile_store.load()
    kpis = p.get("kpis", {})

    CYCLING_TYPES = "('cycling','road_cycling','road_biking','gravel_cycling','mountain_biking','indoor_cycling','virtual_ride','spinning')"
    RUNNING_TYPES = "('running','treadmill_running','trail_running')"

    actuals_sql = f"""
    WITH deduped AS (
      SELECT date, activity_type, distance_m, duration_s, elevation_gain_m
      FROM `{PROJECT_ID}.garmin.garmin_activities`
      WHERE date >= FORMAT_DATE('%Y-%m-%d', DATE_TRUNC(CURRENT_DATE(), WEEK(MONDAY)))
      QUALIFY ROW_NUMBER() OVER (PARTITION BY activity_id ORDER BY run_date DESC) = 1
    )
    SELECT
      COALESCE(SUM(CASE WHEN activity_type IN {CYCLING_TYPES} THEN distance_m ELSE 0 END), 0) / 1000.0 AS cycling_km,
      COALESCE(SUM(CASE WHEN activity_type IN {RUNNING_TYPES} THEN distance_m ELSE 0 END), 0) / 1000.0 AS running_km,
      COALESCE(SUM(duration_s), 0) / 3600.0 AS hours,
      COUNT(DISTINCT date) AS active_days,
      COALESCE(SUM(elevation_gain_m), 0) AS elevation_m,
      COALESCE(SUM(CASE WHEN activity_type IN {CYCLING_TYPES} THEN elevation_gain_m ELSE 0 END), 0) AS cycling_elevation_m,
      COALESCE(SUM(CASE WHEN activity_type IN {RUNNING_TYPES} THEN elevation_gain_m ELSE 0 END), 0) AS running_elevation_m,
      COUNT(*) AS activity_count
    FROM deduped
    """

    prev_week_sql = f"""
    WITH deduped AS (
      SELECT date, activity_type, distance_m, duration_s, elevation_gain_m
      FROM `{PROJECT_ID}.garmin.garmin_activities`
      WHERE date >= FORMAT_DATE('%Y-%m-%d', DATE_TRUNC(DATE_SUB(CURRENT_DATE(), INTERVAL 1 WEEK), WEEK(MONDAY)))
        AND date < FORMAT_DATE('%Y-%m-%d', DATE_TRUNC(CURRENT_DATE(), WEEK(MONDAY)))
      QUALIFY ROW_NUMBER() OVER (PARTITION BY activity_id ORDER BY run_date DESC) = 1
    )
    SELECT
      COALESCE(SUM(CASE WHEN activity_type IN {CYCLING_TYPES} THEN distance_m ELSE 0 END), 0) / 1000.0 AS cycling_km,
      COALESCE(SUM(CASE WHEN activity_type IN {RUNNING_TYPES} THEN distance_m ELSE 0 END), 0) / 1000.0 AS running_km,
      COALESCE(SUM(duration_s), 0) / 3600.0 AS hours,
      COUNT(DISTINCT date) AS active_days,
      COALESCE(SUM(elevation_gain_m), 0) AS elevation_m,
      COALESCE(SUM(CASE WHEN activity_type IN {CYCLING_TYPES} THEN elevation_gain_m ELSE 0 END), 0) AS cycling_elevation_m,
      COALESCE(SUM(CASE WHEN activity_type IN {RUNNING_TYPES} THEN elevation_gain_m ELSE 0 END), 0) AS running_elevation_m,
      COUNT(*) AS activity_count
    FROM deduped
    """

    history_sql = f"""
    WITH deduped AS (
      SELECT date, activity_type, distance_m, duration_s, elevation_gain_m
      FROM `{PROJECT_ID}.garmin.garmin_activities`
      WHERE date >= FORMAT_DATE('%Y-%m-%d', DATE_SUB(CURRENT_DATE(), INTERVAL 12 WEEK))
      QUALIFY ROW_NUMBER() OVER (PARTITION BY activity_id ORDER BY run_date DESC) = 1
    )
    SELECT
      FORMAT_DATE('%Y-%m-%d', DATE_TRUNC(CAST(date AS DATE), WEEK(MONDAY))) AS week_start,
      COALESCE(SUM(CASE WHEN activity_type IN {CYCLING_TYPES} THEN distance_m ELSE 0 END), 0) / 1000.0 AS cycling_km,
      COALESCE(SUM(CASE WHEN activity_type IN {RUNNING_TYPES} THEN distance_m ELSE 0 END), 0) / 1000.0 AS running_km,
      COALESCE(SUM(duration_s), 0) / 3600.0 AS hours,
      COUNT(DISTINCT date) AS active_days,
      COALESCE(SUM(elevation_gain_m), 0) AS elevation_m,
      COALESCE(SUM(CASE WHEN activity_type IN {CYCLING_TYPES} THEN elevation_gain_m ELSE 0 END), 0) AS cycling_elevation_m,
      COALESCE(SUM(CASE WHEN activity_type IN {RUNNING_TYPES} THEN elevation_gain_m ELSE 0 END), 0) AS running_elevation_m,
      COUNT(*) AS activity_count
    FROM deduped
    GROUP BY week_start
    ORDER BY week_start
    """

    weight_sql = f"""
    SELECT weight_lbs, body_fat_pct, date
    FROM `{PROJECT_ID}.garmin.garmin_stats`
    WHERE weight_lbs IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (PARTITION BY date ORDER BY run_date DESC, timestamp DESC) = 1
    ORDER BY date DESC
    LIMIT 1
    """

    # Only finished days that have both numbers. Counting burn on days without food
    # logged would make a gap in logging look like a deficit.
    cal_week_sql = f"""
    WITH burned AS (
      SELECT date, cals_total FROM `{PROJECT_ID}.garmin.garmin_stats`
      WHERE date >= FORMAT_DATE('%Y-%m-%d', DATE_TRUNC(CURRENT_DATE('Europe/London'), WEEK(MONDAY)))
        AND date < FORMAT_DATE('%Y-%m-%d', CURRENT_DATE('Europe/London'))
      QUALIFY ROW_NUMBER() OVER (PARTITION BY date ORDER BY run_date DESC, timestamp DESC) = 1
    )
    SELECT COUNT(*) AS days, SUM(b.cals_total) AS total_burned, SUM(e.calories_eaten) AS total_eaten
    FROM burned b JOIN {season_data.food_days()} e USING (date)
    WHERE b.cals_total IS NOT NULL AND e.logged
    """

    this_week_sql = f"""
    WITH deduped AS (
      SELECT date, title, activity_type, duration_s, distance_m, avg_hr
      FROM `{PROJECT_ID}.garmin.garmin_activities`
      WHERE date >= FORMAT_DATE('%Y-%m-%d', DATE_TRUNC(CURRENT_DATE(), WEEK(MONDAY)))
      QUALIFY ROW_NUMBER() OVER (PARTITION BY activity_id ORDER BY run_date DESC) = 1
    )
    SELECT date, title, activity_type, duration_s, distance_m, avg_hr
    FROM deduped
    ORDER BY date DESC
    """

    # Steps live in garmin_stats (daily wellness snapshots), not garmin_activities
    # like the other weekly KPIs, so this needs its own dedup-per-date query rather
    # than folding into actuals_sql.
    weekly_steps_sql = f"""
    SELECT COALESCE(SUM(steps), 0) AS total_steps
    FROM (
      SELECT date, steps
      FROM `{PROJECT_ID}.garmin.garmin_stats`
      WHERE date >= FORMAT_DATE('%Y-%m-%d', DATE_TRUNC(CURRENT_DATE(), WEEK(MONDAY)))
      QUALIFY ROW_NUMBER() OVER (PARTITION BY date ORDER BY run_date DESC, timestamp DESC) = 1
    )
    """

    try:
        import asyncio
        import bq_cache
        (
            actuals_rows, prev_week_rows, history_rows,
            weight_rows, cal_week_rows, week_act_rows,
            weekly_steps_rows, extra,
        ) = await asyncio.gather(
            asyncio.to_thread(bq_cache.query, client, actuals_sql),
            asyncio.to_thread(bq_cache.query, client, prev_week_sql),
            asyncio.to_thread(bq_cache.query, client, history_sql),
            asyncio.to_thread(bq_cache.query, client, weight_sql),
            asyncio.to_thread(bq_cache.query, client, cal_week_sql),
            asyncio.to_thread(bq_cache.query, client, this_week_sql),
            asyncio.to_thread(bq_cache.query, client, weekly_steps_sql),
            asyncio.to_thread(season_data.get_goal_weeks, date.today() - timedelta(days=date.today().weekday())),
        )
    except Exception as exc:
        LOGGER.exception("Goals analytics BQ error: %s", exc)
        raise _GoalsDataError(str(exc)) from exc

    _LBS_TO_KG = 1 / 2.20462
    _ELEV_RATIO = 8.0  # Naismith/Scarf: 1m of climb ≈ 8m of flat distance

    today_date = date.today()
    wday = today_date.weekday()
    week_start_date = today_date - timedelta(days=wday)
    week_end_date = week_start_date + timedelta(days=6)

    def _parse_actuals(rows):
        if not rows:
            return {
                "cycling_km": 0, "running_km": 0, "hours": 0, "active_days": 0,
                "elevation_m": 0, "activity_count": 0,
                "cycling_km_adjusted": 0, "running_km_adjusted": 0,
            }
        r = rows[0]
        cycling_km = float(r["cycling_km"])
        running_km = float(r["running_km"])
        cycling_elevation_m = float(r["cycling_elevation_m"])
        running_elevation_m = float(r["running_elevation_m"])
        return {
            "cycling_km": round(cycling_km, 1),
            "running_km": round(running_km, 1),
            "hours": round(float(r["hours"]), 1),
            "active_days": int(r["active_days"]),
            "elevation_m": int(round(float(r["elevation_m"]))),
            "activity_count": int(r["activity_count"]),
            "cycling_km_adjusted": round(cycling_km + (cycling_elevation_m / 1000.0) * _ELEV_RATIO, 1),
            "running_km_adjusted": round(running_km + (running_elevation_m / 1000.0) * _ELEV_RATIO, 1),
        }

    actuals = _parse_actuals(actuals_rows)
    prev_week = _parse_actuals(prev_week_rows)
    actuals["steps"] = int(weekly_steps_rows[0]["total_steps"]) if weekly_steps_rows else 0

    actuals.update({k: extra["weeks"][-1][k] for k in ("strength", "food_days")})

    weight_latest = None
    if weight_rows:
        r = weight_rows[0]
        weight_latest = {
            "weight_kg": round(float(r["weight_lbs"]) * _LBS_TO_KG, 1) if r["weight_lbs"] else None,
            "body_fat_pct": round(float(r["body_fat_pct"]), 1) if r["body_fat_pct"] else None,
            "date": str(r["date"]),
            "start_kg": extra["start_kg"],
        }

    calories_week = {"days": 0, "net_per_day": None}
    if cal_week_rows and cal_week_rows[0]["days"]:
        r = cal_week_rows[0]
        calories_week = {"days": int(r["days"]),
                         "net_per_day": round((r["total_burned"] - r["total_eaten"]) / r["days"])}

    def _parse_history_row(r):
        cycling_km = float(r["cycling_km"])
        running_km = float(r["running_km"])
        cycling_elevation_m = float(r["cycling_elevation_m"])
        running_elevation_m = float(r["running_elevation_m"])
        return {
            "week_start": str(r["week_start"]),
            "cycling_km": round(cycling_km, 1),
            "running_km": round(running_km, 1),
            "hours": round(float(r["hours"]), 1),
            "active_days": int(r["active_days"]),
            "elevation_m": int(round(float(r["elevation_m"]))),
            "activity_count": int(r["activity_count"]),
            "cycling_km_adjusted": round(cycling_km + (cycling_elevation_m / 1000.0) * _ELEV_RATIO, 1),
            "running_km_adjusted": round(running_km + (running_elevation_m / 1000.0) * _ELEV_RATIO, 1),
        }

    rode = {str(r["week_start"]): _parse_history_row(r) for r in history_rows}
    history = [{**_parse_actuals([]), **rode.get(w["week_start"], {}), **w} for w in extra["weeks"]]

    this_week_activities = [
        {
            "date": str(r["date"]),
            "title": r["title"] or "",
            "activity_type": (r["activity_type"] or "unknown").lower(),
            "duration_s": float(r["duration_s"]) if r["duration_s"] is not None else None,
            "distance_m": float(r["distance_m"]) if r["distance_m"] is not None else None,
            "avg_hr": float(r["avg_hr"]) if r["avg_hr"] is not None else None,
        }
        for r in week_act_rows
    ]

    import goals
    return {
        "kpis": goals.for_stage(kpis, extra["phase"]),
        "actuals": actuals,
        "prev_week": prev_week,
        "weight_latest": weight_latest,
        "calories_week": calories_week,
        "history": history,
        "this_week_activities": this_week_activities,
        "week_start": week_start_date.isoformat(),
        "week_end": week_end_date.isoformat(),
    }


@app.get("/api/analytics/goals")
async def api_goals_analytics(request: Request):
    session = _require_session(request)
    try:
        data = await _compute_goals_data(session["email"])
    except _GoalsDataError as exc:
        return JSONResponse({"error": str(exc)}, status_code=500)
    return JSONResponse(data)


@app.get("/api/plan/progress")
async def api_plan_progress(request: Request):
    _require_session(request)
    import asyncio
    import plan_progress
    import plan_store
    try:
        data = await asyncio.to_thread(plan_progress.get_plan_progress)
    except Exception as exc:
        LOGGER.exception("plan progress error: %s", exc)
        return JSONResponse({"error": str(exc)}, status_code=500)
    if data.get("active"):
        data["plan"] = plan_store.load()
    return JSONResponse(data)


@app.post("/api/plan/create")
async def api_plan_create(request: Request):
    session = _require_session(request)
    import feature_flags
    if feature_flags.USE_GARMIN_COACHING_PLAN:
        return JSONResponse(
            {"error": "Custom plan creation is off — this app follows your Garmin Coach plan."},
            status_code=400,
        )
    import asyncio
    import plan_progress
    from datetime import date

    form = await request.form()
    goal_text = (form.get("goal_text", "") or "").strip()
    target_date_str = (form.get("target_date", "") or "").strip()
    discipline = (form.get("discipline", "cycling") or "cycling").strip()

    if not goal_text:
        return JSONResponse({"error": "Please describe your goal."}, status_code=400)
    try:
        target = date.fromisoformat(target_date_str)
    except ValueError:
        return JSONResponse({"error": "Target date must be YYYY-MM-DD."}, status_code=400)
    if target <= date.today():
        return JSONResponse({"error": "Target date needs to be in the future."}, status_code=400)

    try:
        plan = await asyncio.to_thread(
            plan_progress.build_and_save_plan, goal_text, target, discipline, session["email"],
        )
    except Exception as exc:
        LOGGER.exception("plan create error: %s", exc)
        return JSONResponse({"error": str(exc)}, status_code=500)
    return JSONResponse(plan)


@app.post("/api/plan/sync-calendar")
async def api_plan_sync_calendar(request: Request):
    """Bulk-create Google Calendar events for every upcoming, non-rest plan session
    that doesn't already have one. Separate from the chat tool's per-session flow
    (agent.create_training_event) — this is the /plan page's explicit "Sync to
    calendar" button, a deliberate user-initiated bulk action, not something the
    agent does on its own (see system_prompt.txt's Training Plan section)."""
    session = _require_session(request)
    import asyncio
    import calendar_store
    import plan_store
    from datetime import date

    def _sync() -> dict:
        plan = plan_store.load()
        if not plan.get("active"):
            return {"synced": 0, "skipped": 0, "error": "No active training plan."}

        today_iso = date.today().isoformat()
        sessions = plan.get("sessions") or []
        updated = list(sessions)
        todo = [i for i, s in enumerate(sessions)
                if s.get("session_type") != "rest" and s.get("date", "") >= today_iso and not s.get("calendar_event_id")]
        results = calendar_store.create_events(session["email"], [sessions[i] for i in todo], calendar_store.default_calendar()["id"])
        for i, r in zip(todo, results):
            if r["ok"]:
                updated[i] = {**sessions[i], "calendar_event_id": r["event_id"]}
        synced = sum(r["ok"] for r in results)
        not_connected = any(r.get("not_connected") for r in results)
        skipped = 0 if not_connected else len(results) - synced
        if synced:
            plan_store.save({**plan, "sessions": updated})
            import calendar_sync
            import duathlon
            usual = calendar_store.default_calendar()
            for i, r in zip(todo, results):
                if r["ok"]:
                    s = sessions[i]
                    calendar_sync.record(r["event_id"], s["title"], s["date"], s["id"], usual["id"], usual["name"], duathlon.session_sport(s))

        out = {"synced": synced, "skipped": skipped}
        if not_connected:
            out["error"] = "Calendar not connected — sign out and back in to grant access."
        return out

    try:
        result = await asyncio.to_thread(_sync)
    except Exception as exc:
        LOGGER.exception("plan sync-calendar error: %s", exc)
        return JSONResponse({"error": str(exc)}, status_code=500)
    return JSONResponse(result)


# ---------------------------------------------------------------------------
# Garmin sync
# ---------------------------------------------------------------------------

def _cloud_run_token() -> str:
    """Return a short-lived access token for the Cloud Run API using ADC."""
    import google.auth
    import google.auth.transport.requests
    creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    creds.refresh(google.auth.transport.requests.Request())
    return creds.token


def _wait_for_execution_and_warm_cache(base: str, headers: dict, trigger_time, max_wait_s: int = 480) -> None:
    """Poll the job's executions until the one we just triggered actually
    completes (or max_wait_s elapses), then clear + re-warm the BQ cache.

    Replaces a fixed 180s delay guess: a real run was traced end-to-end and
    took ~230s from trigger to its BigQuery write landing, so the old guess
    could (and did) fire before the new data existed, re-warming the cache
    with stale pre-sync results for the rest of its TTL. Runs in a background
    thread, so plain synchronous httpx (not the route's AsyncClient).

    `trigger_time` guards against matching a *previous* execution that
    happens to already show completionTime in an early poll, before the API
    has registered the new one yet — only an execution created at or after
    the trigger counts.
    """
    import time as _time
    from datetime import datetime as _datetime
    import httpx as _httpx
    import bq_cache
    from agent import warm_bq_cache

    deadline = _time.monotonic() + max_wait_s
    completed = False
    with _httpx.Client(timeout=15) as client:
        while _time.monotonic() < deadline:
            _time.sleep(10)
            try:
                resp = client.get(f"{base}/executions", headers=headers, params={"pageSize": 5})
                if resp.status_code != 200:
                    continue
                for ex in resp.json().get("executions", []):
                    create_time_str = ex.get("createTime")
                    if not create_time_str or not ex.get("completionTime"):
                        continue
                    create_time = _datetime.fromisoformat(create_time_str.replace("Z", "+00:00"))
                    if create_time >= trigger_time:
                        completed = True
                        break
            except Exception as exc:
                LOGGER.warning("Polling sync execution failed (will retry): %s", exc)
            if completed:
                break

    if not completed:
        LOGGER.warning("Gave up waiting for Garmin sync execution after %ss — warming cache anyway", max_wait_s)

    bq_cache.clear()
    try:
        warm_bq_cache()
    except Exception as exc:
        LOGGER.warning("BQ cache warm after sync failed: %s", exc)


@app.post("/api/garmin/sync")
async def garmin_sync(request: Request):
    """Trigger the Garmin data-pull Cloud Run Job (max 1 concurrent execution)."""
    _require_session(request)

    base = (
        f"https://run.googleapis.com/v2/projects/{PROJECT_ID}"
        f"/locations/{GARMIN_JOB_REGION}/jobs/{GARMIN_JOB_NAME}"
    )
    try:
        token = _cloud_run_token()
    except Exception as exc:
        LOGGER.error("Could not obtain Cloud Run token: %s", exc)
        return JSONResponse({"status": "error", "message": "Auth error — check service account permissions."}, status_code=500)

    headers = {"Authorization": f"Bearer {token}"}

    try:
        async with httpx.AsyncClient(timeout=15) as client:
            # Check for an already-running execution
            list_resp = await client.get(f"{base}/executions", headers=headers, params={"pageSize": 10})
            if list_resp.status_code == 200:
                executions = list_resp.json().get("executions", [])
                for ex in executions:
                    if ex.get("completionTime") is None and ex.get("runningCount", 0) > 0:
                        return JSONResponse({"status": "running", "message": "A sync is already in progress. Check back in a few minutes."})
            elif list_resp.status_code == 403:
                LOGGER.error("Permission denied listing executions: %s", list_resp.text)
                return JSONResponse({"status": "error", "message": "Permission denied (403). Run: make scheduler-iam"}, status_code=500)
            elif list_resp.status_code != 404:
                LOGGER.warning("Could not list executions: %s %s", list_resp.status_code, list_resp.text)

            # Trigger a new execution
            from datetime import datetime, timezone
            trigger_time = datetime.now(timezone.utc)
            run_resp = await client.post(f"{base}:run", headers=headers, json={})
            if run_resp.status_code in (200, 202):
                import threading
                import bq_cache
                bq_cache.clear()
                # Re-warm once the triggered execution actually completes, not a
                # fixed-delay guess — see _wait_for_execution_and_warm_cache.
                threading.Thread(
                    target=_wait_for_execution_and_warm_cache,
                    args=(base, headers, trigger_time),
                    daemon=True,
                ).start()
                return JSONResponse({"status": "triggered", "message": "Garmin data sync started. This usually takes 1–2 minutes."})
            else:
                LOGGER.error("Cloud Run job trigger failed: %s %s", run_resp.status_code, run_resp.text)
                return JSONResponse(
                    {"status": "error", "message": f"Failed to start job ({run_resp.status_code}). Check Cloud Run permissions."},
                    status_code=500,
                )
    except httpx.TimeoutException:
        LOGGER.error("Cloud Run API timed out during garmin sync")
        return JSONResponse({"status": "error", "message": "Request timed out — the Cloud Run API was slow. Try again."}, status_code=500)
    except Exception as exc:
        LOGGER.error("Unexpected error in garmin_sync: %s", exc)
        return JSONResponse({"status": "error", "message": f"Unexpected error: {exc}"}, status_code=500)


# ---------------------------------------------------------------------------
# Health check
# ---------------------------------------------------------------------------

@app.on_event("startup")
async def startup_event():
    """Pre-warm the BQ cache in the background so the first query is fast."""
    import threading
    from agent import warm_bq_cache
    threading.Thread(target=warm_bq_cache, daemon=True).start()


@app.get("/api/health")
async def health():
    # Was "/health" — that path is already taken by health_analytics_page above
    # (the user-facing Health tab, linked from base.html and push notifications),
    # registered first, so it always won the route match and this liveness check
    # was permanently unreachable (redirected to /login like every other page
    # instead of returning {"status": "ok"}).
    #
    # First renamed to the conventional "/healthz" — but Cloud Run/Google
    # Frontend reserves that exact literal path at the infrastructure level
    # and intercepts it before it ever reaches the container (confirmed live:
    # every other variant, e.g. "/health-check" or "/api/healthz", reaches
    # this app fine and gets a normal FastAPI 404 — only the literal
    # "/healthz" gets Google's own generic HTML 404 instead). Moved under
    # the app's existing /api/ prefix instead, which isn't reserved.
    return {"status": "ok"}


# ---------------------------------------------------------------------------
# PWA assets
# ---------------------------------------------------------------------------

def _make_png(size: int) -> bytes:
    """Generate a solid #1a73e8 PNG at the given square size (stdlib only)."""
    r, g, b = 26, 115, 232
    raw = b"".join(b"\x00" + bytes([r, g, b] * size) for _ in range(size))

    def chunk(tag: bytes, data: bytes) -> bytes:
        c = tag + data
        return struct.pack(">I", len(data)) + c + struct.pack(">I", zlib.crc32(c) & 0xFFFFFFFF)

    return (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", struct.pack(">IIBBBBB", size, size, 8, 2, 0, 0, 0))
        + chunk(b"IDAT", zlib.compress(raw))
        + chunk(b"IEND", b"")
    )


@app.get("/manifest.json")
async def manifest():
    data = {
        "name": "Health Coach",
        "short_name": "HealthCoach",
        "description": "Your personal AI health and wellness coach, with a cycling specialty.",
        "id": "/",
        "start_url": "/",
        "scope": "/",
        "display": "standalone",
        "background_color": "#1e40af",
        "theme_color": "#2563eb",
        "orientation": "portrait-primary",
        "icons": [
            {"src": "/icon-192.png", "sizes": "192x192", "type": "image/png", "purpose": "any"},
            {"src": "/icon-512.png", "sizes": "512x512", "type": "image/png", "purpose": "any"},
            {"src": "/icon-512.png", "sizes": "512x512", "type": "image/png", "purpose": "maskable"},
        ],
    }
    return JSONResponse(data, headers={"Cache-Control": "public, max-age=86400"})


@app.get("/icon-192.png")
async def icon_192():
    return Response(_make_png(192), media_type="image/png",
                    headers={"Cache-Control": "public, max-age=86400"})


@app.get("/icon-512.png")
async def icon_512():
    return Response(_make_png(512), media_type="image/png",
                    headers={"Cache-Control": "public, max-age=86400"})


@app.get("/icon.svg")
async def icon():
    svg = """<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 512 512">
  <rect width="512" height="512" rx="112" fill="#1a73e8"/>
  <circle cx="160" cy="320" r="80" fill="none" stroke="white" stroke-width="28"/>
  <circle cx="160" cy="320" r="14" fill="white"/>
  <circle cx="352" cy="320" r="80" fill="none" stroke="white" stroke-width="28"/>
  <circle cx="352" cy="320" r="14" fill="white"/>
  <polyline points="160,320 230,180 352,320" fill="none" stroke="white" stroke-width="28" stroke-linejoin="round" stroke-linecap="round"/>
  <line x1="230" y1="180" x2="210" y2="320" stroke="white" stroke-width="22" stroke-linecap="round"/>
  <line x1="230" y1="180" x2="290" y2="168" stroke="white" stroke-width="22" stroke-linecap="round"/>
  <line x1="280" y1="168" x2="310" y2="185" stroke="white" stroke-width="18" stroke-linecap="round"/>
  <line x1="190" y1="200" x2="165" y2="192" stroke="white" stroke-width="18" stroke-linecap="round"/>
  <line x1="155" y1="192" x2="210" y2="192" stroke="white" stroke-width="18" stroke-linecap="round"/>
</svg>"""
    return Response(svg, media_type="image/svg+xml", headers={"Cache-Control": "public, max-age=86400"})


@app.get("/sw.js")
async def service_worker():
    js = """
const CACHE = 'cycling-coach-v1';

self.addEventListener('install', () => self.skipWaiting());
self.addEventListener('activate', e => e.waitUntil(clients.claim()));

self.addEventListener('fetch', e => {
  if (e.request.method !== 'GET') return;
  e.respondWith(fetch(e.request).catch(() => caches.match(e.request)));
});

self.addEventListener('push', e => {
  let payload = { title: 'Health Coach', body: 'Tap to open your coaching dashboard.', url: '/' };
  try { payload = { ...payload, ...e.data.json() }; } catch (_) {}
  e.waitUntil(
    self.registration.showNotification(payload.title, {
      body: payload.body,
      icon: '/icon-192.png',
      badge: '/icon-192.png',
      // Dev and live both send reminders, so the same one can arrive twice. A
      // matching tag replaces the first instead of stacking a second.
      tag: payload.id || payload.title + new Date().toDateString(),
      renotify: true,
      data: { url: payload.url },
      actions: payload.actions || [],  // phones that can't show buttons ignore them
    }).then(() => payload.id && fetch('/api/push/seen', {
      // Tells the server it reached the screen. Without this it's sent again.
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ id: payload.id }),
    }).catch(() => {}))
  );
});

// The browser can replace a registration on its own. Save the new one, or every
// reminder after that goes nowhere.
self.addEventListener('pushsubscriptionchange', e => {
  e.waitUntil((async () => {
    const { publicKey } = await (await fetch('/api/push/vapid-key')).json();
    const raw = atob(publicKey.replace(/-/g, '+').replace(/_/g, '/'));
    const sub = await self.registration.pushManager.subscribe({
      userVisibleOnly: true, applicationServerKey: Uint8Array.from(raw, c => c.charCodeAt(0)),
    });
    await fetch('/api/push/subscribe', {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(sub.toJSON()),
    });
  })());
});

self.addEventListener('notificationclick', e => {
  e.notification.close();
  const open = () => clients.openWindow(e.notification.data?.url || '/');
  if (!e.action) return e.waitUntil(open());
  // An answer about an injury, such as score:<id>:3. If it can't be saved, open the page instead.
  const [what, id, pain] = e.action.split(':');
  e.waitUntil(fetch('/api/injuries', {
    method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ do: what, id, pain }),
  }).then(r => { if (!r.ok) throw new Error(); }).catch(open));
});
"""
    return Response(js, media_type="application/javascript", headers={"Cache-Control": "no-cache"})


# ---------------------------------------------------------------------------
# Push notification routes
# ---------------------------------------------------------------------------

@app.get("/api/push/vapid-key")
async def push_vapid_key(request: Request):
    _require_session(request)
    import vapid_store
    public_key, _ = vapid_store.get_keys()
    return JSONResponse({"publicKey": public_key})


@app.post("/api/push/subscribe")
async def push_subscribe(request: Request):
    session = _require_session(request)
    body = await request.json()
    import push_store
    push_store.save_subscription(session["email"], body)
    return JSONResponse({"status": "subscribed"})


@app.post("/api/push/unsubscribe")
async def push_unsubscribe(request: Request):
    session = _require_session(request)
    body = await request.json()
    endpoint = body.get("endpoint", "")
    import push_store
    push_store.remove_subscription(session["email"], endpoint)
    return JSONResponse({"status": "unsubscribed"})


@app.post("/api/push/seen")
async def push_seen(request: Request):
    """The phone has put this notification on its screen."""
    session = _require_session(request)
    import asyncio
    import season_data
    import season_store
    push_id = str((await request.json()).get("id") or "")
    known = await asyncio.to_thread(season_store._read_live)
    if f":{session['email']}:" not in push_id or push_id not in (known[0].get("pushes") or {}):
        raise HTTPException(status_code=404, detail="No such notification")
    await asyncio.to_thread(season_store.note_push, push_id, seen=season_data.now_local().isoformat(timespec="seconds"))
    LOGGER.info("Push shown on the phone: %s", push_id)
    return JSONResponse({"ok": True})


@app.get("/api/push/last")
async def push_last(request: Request):
    """The latest notification, for Settings: when it went and whether it was shown."""
    session = _require_session(request)
    import asyncio
    import season_store
    data, _ = await asyncio.to_thread(season_store._read_live)  # Settings watches this change
    pushes = [p for i, p in (data.get("pushes") or {}).items() if p.get("at") and f":{session['email']}:" in i]
    return JSONResponse({"last": max(pushes, key=lambda p: p["at"], default=None), "confirms": bool(data.get("push_confirms"))})


@app.post("/api/push/test")
async def push_test(request: Request):
    """Send a test notification to all subscriptions for the logged-in user."""
    session = _require_session(request)
    import push_store, vapid_store
    _, private_key = vapid_store.get_keys()
    subs = push_store.get_subscriptions(session["email"])
    if not subs:
        return JSONResponse({"sent": 0, "message": "No push subscriptions found. Enable notifications first."})
    import asyncio
    import season_data
    import season_store
    now = season_data.now_local()
    push_id = f"{now:%Y%m%d%H%M%S}:{session['email']}:test"
    await asyncio.to_thread(season_store.note_push, push_id, title="Test notification", at=now.isoformat(timespec="seconds"))
    sent = await asyncio.to_thread(
        _send_push_to_subs, subs, session["email"],
        "Test notification",
        "Push notifications are working for Health Coach!",
        private_key, push_id=push_id,
    )
    return JSONResponse({"sent": sent})


async def _check_goal_achievements(email: str, subs: list, private_key: str, hour: int) -> int:
    """Announce new achievements and weekly goals, once each. Returns push count.

    What's been announced lives in the season store. Live and dev both poll every five
    minutes against the same store, so an id is claimed there before anything is sent.
    """
    import asyncio
    import json as _json

    import achievements
    import coaching_log
    import season_data
    import season_store

    try:
        goals, medals = await asyncio.gather(
            _compute_goals_data(email), asyncio.to_thread(season_data.get_achievements))
    except Exception as exc:
        LOGGER.warning("achievement check skipped, data unavailable: %s", exc)
        return 0

    daytime = 8 <= hour < 22
    found = [{"id": h["id"], "text": h["label"], "context": {"type": "kpi", **h}}
             for h in achievements.weekly_hits(goals["kpis"], goals["actuals"], goals["week_start"])]
    # Medals keep until morning. A weekly goal can't: the week may be over by then.
    if daytime:
        found += [{"id": m["id"], "text": achievements.medal_text(m), "context": {"type": "medal", **m}}
                  for m in medals["medals"]]
    try:
        fresh = await asyncio.to_thread(season_store.claim, "announced", found, [m["id"] for m in medals["medals"]])
    except Exception as exc:
        LOGGER.warning("achievement claim failed, will retry next poll: %s", exc)
        return 0
    if not fresh:
        return 0
    for item in fresh:
        coaching_log.save_insight(
            PROJECT_ID, "system-achievements", email, category="milestone",
            content=item["text"], context=_json.dumps(item["context"]),
        )
    if not daytime:
        return 0
    title = "New achievement 🏅" if len(fresh) == 1 else f"{len(fresh)} new achievements 🏅"
    return _send_push_to_subs(
        subs, email, title, " · ".join(i["text"] for i in fresh[:3]), private_key, url="/achievements")


async def _check_plan_milestones(email: str, subs: list, private_key: str) -> int:
    """Detect training-plan stage completions and celebrate them, mirroring
    _check_goal_achievements's wiring exactly (self-deduping via milestone_state
    persisted in the plan, so each stage only fires once).
    """
    import json as _json

    import plan_progress
    import plan_store

    try:
        plan = plan_store.load()
        if not plan.get("active"):
            return 0
        events, updated_state = plan_progress.evaluate_plan_milestones(plan, plan.get("milestone_state"))
        plan_store.save({**plan, "milestone_state": updated_state})
    except Exception as exc:
        LOGGER.warning("plan milestone check skipped: %s", exc)
        return 0

    import coaching_log
    sent = 0
    for ev in events:
        content = f"Finished your {ev['label']} — {ev['completed']}/{ev['total']} sessions done."
        coaching_log.save_insight(
            PROJECT_ID, "system-training-plan", email,
            category="goal_progress",
            content=content,
            context=_json.dumps(ev),
        )
        sent += _send_push_to_subs(subs, email, "🎉 Training plan milestone", content, private_key, url="/training")
    return sent


async def _send_daily_reminders(email: str, subs: list, private_key: str, reminders: dict, now) -> int:
    """Check-ins, training, and Sunday's planning and review. Each is worded from today's data, stays
    quiet if there's nothing left to do, and goes out once however many copies of the
    app are running."""
    import asyncio
    import reminders as rules
    import review
    import season_data
    import season_store

    due = [k for k in rules.BUILD if rules.is_on(k, reminders, now) and rules.due(now, rules.time_of(k, reminders))]
    # Any the phone never confirmed go again, if there's still something to say. Not until
    # it has confirmed one, or an old copy of the app would be sent everything four times.
    kept = await asyncio.to_thread(season_store.load)
    pushes = kept.get("pushes") or {}
    again = {k: n for k in rules.BUILD if rules.is_on(k, reminders, now) and kept.get("push_confirms")
             and (p := pushes.get(f"{now.date()}:{email}:{k}")) and (n := rules.next_try(now, p))}
    due = [k for k in due if f"{now.date()}:{email}:{k}" not in pushes] + list(again)
    messages: list = []
    if due:
        try:
            day = await asyncio.to_thread(season_data.get_next, email)
            messages = [(k, rules.BUILD[k](day, day["log"])) for k in due]
        except Exception as exc:
            LOGGER.warning("Reminder data unavailable, sending plain ones: %s", exc)
            plain = {"morning_checkin": ("Morning check-in 🌅", "How are you feeling today?", "/checkin?t=morning"),
                     "training_reminder": ("Time to move", "Open the app to see today's plan.", "/training"),
                     "evening_checkin": ("Evening check-in 🌙", "How did today go?", "/checkin?t=evening"),
                     "week_plan": ("Plan your week 🗓️", "Cycling to work, dinners, late nights: add them and your training fits around it.", "/training/week")}
            messages = [(k, plain.get(k)) for k in due]  # nothing to say about an injury without knowing about it
    if now.weekday() == 6 and reminders.get("weekly_digest_enabled") and rules.due(now, reminders.get("weekly_digest_time", "19:00")):
        try:
            messages.append(("weekly_digest", review.notification(await asyncio.to_thread(season_data.get_review))))
        except Exception as exc:
            LOGGER.warning("Weekly review unavailable: %s", exc)
            messages.append(("weekly_digest", ("Your week in review 📊", "Open the app to see how it went.", "/review")))

    sent = 0
    for key, message in messages:
        n, push_id = again.get(key, 0), f"{now.date()}:{email}:{key}"
        if message and await asyncio.to_thread(season_store.claim_once, push_id + (f":{n}" if n else "")):
            title, body, url, *more = message
            # Noted first: the phone can answer before this returns.
            await asyncio.to_thread(season_store.note_push, push_id, title=title, tries=n, **({} if n else {"at": now.isoformat(timespec="seconds")}))
            sent += await asyncio.to_thread(_send_push_to_subs, subs, email, title, body, private_key, url=url, push_id=push_id, **({"extra": more[0]} if more else {}))
            if n:
                LOGGER.info("Push not confirmed, sent again (%d): %s", n, push_id)
    return sent


@app.post("/api/send-reminders")
async def send_reminders():
    """Called by Cloud Scheduler every 5 min. Sends due reminder notifications."""
    import push_store, vapid_store
    import reminders as reminder_rules
    import season_store
    from datetime import datetime
    try:
        from zoneinfo import ZoneInfo
        now = datetime.now(ZoneInfo("Europe/London"))
    except Exception:
        now = datetime.utcnow()

    current_hhmm = now.strftime("%H:%M")
    _, private_key = vapid_store.get_keys()
    total_sent = 0

    for email in push_store.list_all_emails():
        p = profile_store.load()
        reminders = p.get("reminders", {})
        subs = push_store.get_subscriptions(email)
        if not subs:
            continue

        total_sent += await _send_daily_reminders(email, subs, private_key, reminders, now)

        if reminders.get("skin_check_enabled") and \
                reminder_rules.due(now, reminders.get("skin_check_time", "10:00")):
            import skin_bq
            try:
                due = skin_bq.count_lesions_needing_check(
                    PROJECT_ID, email, reminders.get("skin_check_frequency_days", 30),
                )
            except Exception as exc:
                LOGGER.warning("skin check reminder query failed: %s", exc)
                due = 0
            if due and season_store.claim_once(f"{now.date()}:{email}:skin"):
                total_sent += _send_push_to_subs(
                    subs, email,
                    "Skin check 🔍",
                    f"{due} tracked spot{'s' if due != 1 else ''} due for a new photo.",
                    private_key,
                    url="/skin",
                )

        total_sent += await _check_goal_achievements(email, subs, private_key, now.hour)
        total_sent += await _check_plan_milestones(email, subs, private_key)

    import asyncio
    import garmin_send
    try:
        await asyncio.to_thread(garmin_send.tick)
    except Exception as exc:
        LOGGER.warning("Garmin sessions not checked: %s", exc)

    LOGGER.info("send-reminders: sent %d notifications at %s", total_sent, current_hhmm)
    return JSONResponse({"sent": total_sent, "time": current_hhmm})


PUSH_TTL_SECS = 3 * 60 * 60


def _send_push_to_subs(
    subs: list,
    email: str,
    title: str,
    body: str,
    private_key_pem: str,
    url: str = "/",
    push_id: str = "",
    extra: dict | None = None,
) -> int:
    """Send a push notification to all subscriptions. Returns count of successful sends.

    ttl matters: pywebpush defaults to 0, which tells the push service to drop the
    message if the phone can't take it that second (asleep, no signal).
    """
    import json as _json
    import push_store
    from py_vapid import Vapid

    try:
        vapid = Vapid.from_pem(private_key_pem.encode("utf-8"))
    except Exception as exc:
        LOGGER.error("Push: failed to load VAPID private key: %s", exc)
        return 0

    sent = 0
    expired = []
    for sub in subs:
        try:
            from pywebpush import webpush, WebPushException
            webpush(
                subscription_info={
                    "endpoint": sub["endpoint"],
                    "keys": {"p256dh": sub["keys"]["p256dh"], "auth": sub["keys"]["auth"]},
                },
                data=_json.dumps({"title": title, "body": body, "url": url, "id": push_id, **(extra or {})}),
                vapid_private_key=vapid,
                vapid_claims={"sub": "mailto:coach@cycling-coach.app"},
                ttl=PUSH_TTL_SECS,
                headers={"Urgency": "high"},
                timeout=10,
            )
            sent += 1
            LOGGER.info("Push accepted: %s", title)
        except Exception as exc:
            # 404/410 = subscription expired; remove it
            status = getattr(getattr(exc, "response", None), "status_code", None)
            if status in (404, 410):
                expired.append(sub.get("endpoint", ""))
            else:
                # Log the status explicitly (e.g. 401/403 = VAPID key mismatch) so a
                # future silent-failure mode is diagnosable instead of invisible.
                LOGGER.error("Push send error for %s (status=%s): %s", email, status, exc)

    for endpoint in expired:
        push_store.remove_subscription(email, endpoint)
        LOGGER.info("Removed expired subscription for %s", email)

    return sent
