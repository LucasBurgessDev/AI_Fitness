import os
import re

ROOT = os.path.join(os.path.dirname(__file__), "..", "adk_cycling")


def test_settings_form_sends_every_field_the_server_reads():
    """A field missing from the page would be saved back as its default."""
    app = open(os.path.join(ROOT, "app.py")).read()
    page = open(os.path.join(ROOT, "templates", "settings.html")).read()
    handler = app[app.index("async def settings_post("):]
    handler = handler[:handler.index("\n@app.")]
    keys = re.findall(r'"(\w+)"', handler[handler.index("_KPI_KEYS"):handler.index("kpis = {}")])
    read = set(re.findall(r'form\.get\("(\w+)"', handler)) | {f"kpi_{k}_{s}" for k in keys for s in ("enabled", "target")}
    assert len(read) > 25
    assert read <= set(re.findall(r'name="(\w+)"', page))
    assert "**current_profile" in handler
