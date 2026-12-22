"""
Food that reaches Garmin Connect from a linked app such as MyFitnessPal, saved to
garmin.garmin_food so adk_cycling can use it without the day being typed in twice.

Re-reads the last three days on every run, because evening meals are often logged after
the day's last sync. Non-essential: the entrypoint treats a failure here as a warning.
"""
from __future__ import annotations

import logging
import os
from datetime import date, datetime, timedelta, timezone

LOGGER = logging.getLogger(__name__)
TOKEN_DIR = os.getenv("GARMIN_TOKENSTORE", ".garminconnect")
DAYS = 3
CONSUMED_KEYS = ("consumedKilocalories", "caloriesConsumed", "consumedCalories")
PROTEIN_KEYS = ("protein", "proteinGrams", "totalProtein", "proteinInGrams")


def shape(value, depth: int = 0):
    """Field names and types, never the values: this ends up in the job's log."""
    if isinstance(value, dict):
        return {k: shape(v, depth + 1) for k, v in value.items()} if depth < 4 else "{..}"
    if isinstance(value, list):
        return [shape(value[0], depth + 1)] if value else []
    return type(value).__name__


def number(value):
    ok = isinstance(value, (int, float)) and not isinstance(value, bool) and value > 0
    return float(value) if ok else None


def first(data, keys):
    return next((n for k in keys if (n := number((data or {}).get(k))) is not None), None)


def day_food(api, day: str, log_shape: bool = False) -> dict | None:
    """{"date", "calories", "protein_g"}, or None when Garmin has nothing for the day."""
    summary = api.get_user_summary(day) or {}
    calories, protein = first(summary, CONSUMED_KEYS), None
    if log_shape:
        LOGGER.info("Food fields in the daily summary: %s",
                    {k: type(v).__name__ for k, v in summary.items() if "onsum" in k or "alorie" in k})
    try:
        log = api.get_nutrition_daily_food_log(day) or {}
        if log_shape:
            LOGGER.info("Nutrition log fields: %s", shape(log))
        for part in (log, *(v for v in log.values() if isinstance(v, dict))):
            calories = calories or first(part, ("calories", *CONSUMED_KEYS))
            protein = protein or first(part, PROTEIN_KEYS)
    except Exception as exc:  # needs Connect+ on some accounts
        LOGGER.info("No nutrition log for %s: %s", day, type(exc).__name__)
    return {"date": day, "calories": round(calories), "protein_g": protein} if calories else None


def save(project_id: str, rows: list[dict]) -> None:
    from google.cloud import bigquery
    client = bigquery.Client(project=project_id)
    table = f"`{project_id}.garmin.garmin_food`"
    client.query(f"CREATE TABLE IF NOT EXISTS {table} "
                 "(date STRING, calories INT64, protein_g FLOAT64, updated_at TIMESTAMP)").result()
    for r in rows:
        client.query(f"""
            MERGE {table} T USING (SELECT @date AS date, @calories AS calories, @protein AS protein_g, @now AS now) S
            ON T.date = S.date
            WHEN MATCHED AND (T.calories IS DISTINCT FROM S.calories OR T.protein_g IS DISTINCT FROM S.protein_g) THEN
              UPDATE SET calories = S.calories, protein_g = S.protein_g, updated_at = S.now
            WHEN NOT MATCHED THEN
              INSERT (date, calories, protein_g, updated_at) VALUES (S.date, S.calories, S.protein_g, S.now)
        """, job_config=bigquery.QueryJobConfig(query_parameters=[
            bigquery.ScalarQueryParameter("date", "STRING", r["date"]),
            bigquery.ScalarQueryParameter("calories", "INT64", r["calories"]),
            bigquery.ScalarQueryParameter("protein", "FLOAT64", r["protein_g"]),
            bigquery.ScalarQueryParameter("now", "TIMESTAMP", datetime.now(timezone.utc)),
        ])).result()


def main() -> None:
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO").upper(), format="%(levelname)s %(name)s: %(message)s")
    from garminconnect import Garmin
    api = Garmin(os.getenv("GARMIN_EMAIL"), os.getenv("GARMIN_PASSWORD"))
    api.login(tokenstore=TOKEN_DIR)
    days = [(date.today() - timedelta(days=i)).isoformat() for i in range(DAYS)]
    rows = [r for i, d in enumerate(days) if (r := day_food(api, d, log_shape=i == 0))]
    # Saved even when empty, so the table exists for the app to read.
    save(os.environ["BQ_PROJECT_ID"], rows)
    LOGGER.info("Food from Garmin: %d of the last %d days have some", len(rows), DAYS)


if __name__ == "__main__":
    main()
