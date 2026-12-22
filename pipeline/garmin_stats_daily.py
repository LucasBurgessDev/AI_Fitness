from garminconnect import Garmin
from concurrent.futures import ThreadPoolExecutor, Future
from datetime import date, datetime
import csv
import logging
import os
import time
from dotenv import load_dotenv

from activity_filter import load_activity_filter

LOGGER = logging.getLogger(__name__)


def _garmin_with_retry(fn, *args, max_retries=3, **kwargs):
    """Call fn(*args, **kwargs), retrying on Garmin 429 rate-limit errors with exponential backoff."""
    delay = 30
    for attempt in range(max_retries + 1):
        try:
            return fn(*args, **kwargs)
        except Exception as exc:
            is_rate_limit = "429" in str(exc) or "too many requests" in str(exc).lower()
            if is_rate_limit and attempt < max_retries:
                print(f"Rate limited (429), waiting {delay}s (attempt {attempt + 1}/{max_retries})…")
                time.sleep(delay)
                delay = min(delay * 2, 120)
            else:
                raise

# --- CONFIGURATION VIA ENVIRONMENT ---
load_dotenv()
SAVE_PATH = os.getenv("SAVE_PATH")

if SAVE_PATH:
    CSV_FILE = os.path.join(SAVE_PATH, "garmin_stats.csv")
else:
    print("WARNING: SAVE_PATH not set in .env. Using current folder.")
    CSV_FILE = "garmin_stats.csv"

TOKEN_DIR = os.getenv("GARMIN_TOKENSTORE", ".garminconnect")
# -------------------------------------


HEADERS = [
    "Date", "Timestamp",
    "Weight (lbs)", "Muscle Mass (lbs)", "Body Fat %", "Water %",
    "Sleep Total (hr)", "Sleep Deep (hr)", "Sleep REM (hr)", "Sleep Light (hr)", "Sleep Awake (hr)", "Sleep Score",
    "RHR", "Min HR", "Max HR", "Avg Stress",
    "Body Battery", "Body Battery High", "Body Battery Low",
    "Respiration", "SpO2",
    "VO2 Max", "Training Status", "HRV Status", "HRV Avg",
    "Training Readiness", "Fitness Age",
    "Steps", "Step Goal", "Floors Climbed",
    "Cals Total", "Cals Active",
    "Intensity Moderate Mins", "Intensity Vigorous Mins",
    "Race 5K Secs", "Race 10K Secs", "Race Half Secs", "Race Full Secs",
    "ATL", "CTL", "TSB", "Training Load Focus Aerobic %",
    "Lactate Threshold HR", "Lactate Threshold Pace",
    "Activities",
    "Cals Goal",
    "Hydration (mL)", "Hydration Goal (mL)",
    "Body Battery Change (Overnight)",
    "Overnight HR Avg", "Overnight HR Min", "Overnight HR Max",
    "Overnight Stress Avg",
    "Nap Body Battery Gain", "Nap Count",
    "HRV Last Night",
]


def get_safe(data, *keys):
    try:
        for key in keys:
            data = data[key]
        return data
    except (KeyError, TypeError, AttributeError):
        return None


def ensure_folder(path):
    folder_path = os.path.dirname(path)
    if folder_path and not os.path.exists(folder_path):
        os.makedirs(folder_path)


def activity_type_key(act):
    t = act.get("activityType")
    if isinstance(t, dict):
        return (t.get("typeKey") or t.get("typeName") or "")
    return str(act.get("activityType") or act.get("activityTypeName") or act.get("activity_type") or "")


def build_activity_str(api, day_str, flt):
    """
    Pulls activities for the day, then filters using activity_filters.yaml.
    """
    out = ""
    for activity_type_param in ("", None):
        try:
            acts = _garmin_with_retry(api.get_activities_by_date, day_str, day_str, activity_type_param)
            if acts is not None:
                names = []
                for act in acts:
                    tkey = activity_type_key(act)
                    if flt.allows(tkey):
                        names.append(f"{act.get('activityName', 'Activity')} ({str(tkey).lower().replace(' ', '_')})")
                out = "; ".join(names)
                break
        except Exception:
            pass
    return out


def _fetch_sleep(api, today):
    try:
        sleep_data = api.get_sleep_data(today)
        dto = get_safe(sleep_data, "dailySleepDTO") or {}
        sleep_deep  = dto.get("deepSleepSeconds")
        sleep_rem   = dto.get("remSleepSeconds")
        sleep_light = dto.get("lightSleepSeconds")
        sleep_total_raw = dto.get("totalSleepSeconds") or dto.get("totalSleepTime")
        if not sleep_total_raw:
            stages = [s for s in [sleep_deep, sleep_rem, sleep_light] if s]
            sleep_total_raw = sum(stages) if stages else None
        sleep_awake = (dto.get("awakeSleepSeconds") or dto.get("awakeSleepTime")
                       or dto.get("sleepTimeSeconds"))
        sleep_score = get_safe(sleep_data, "dailySleepDTO", "sleepScores", "overall", "value")
        if sleep_score is None:
            sleep_score = dto.get("sleepScore") or dto.get("sleepQualityTypePK")
        if sleep_score is None:
            LOGGER.info(
                "_fetch_sleep: Garmin returned no sleep score for %s (watch likely lacks sleep-score support)",
                today,
            )

        # Overnight HR / stress / Body Battery — minute-level wellness arrays that
        # newer watches (e.g. Vivoactive 5) surface in the same sleep payload.
        # Reduced to nightly summary stats rather than stored as raw arrays.
        hr_points = [p.get("value") for p in (sleep_data.get("sleepHeartRate") or [])
                     if isinstance(p, dict) and p.get("value") is not None]
        stress_points = [p.get("value") for p in (sleep_data.get("sleepStress") or [])
                          if isinstance(p, dict) and p.get("value") is not None and p.get("value") >= 0]
        overnight_hr_avg = round(sum(hr_points) / len(hr_points), 1) if hr_points else None
        overnight_hr_min = min(hr_points) if hr_points else None
        overnight_hr_max = max(hr_points) if hr_points else None
        overnight_stress_avg = round(sum(stress_points) / len(stress_points), 1) if stress_points else None

        return {
            "sleep_total": round(sleep_total_raw / 3600, 2) if sleep_total_raw else None,
            "sleep_deep":  round(sleep_deep  / 3600, 2) if sleep_deep  else None,
            "sleep_rem":   round(sleep_rem   / 3600, 2) if sleep_rem   else None,
            "sleep_light": round(sleep_light / 3600, 2) if sleep_light else None,
            "sleep_awake": round(sleep_awake / 3600, 2) if sleep_awake else None,
            "sleep_score": sleep_score,
            "overnight_hr_avg": overnight_hr_avg,
            "overnight_hr_min": overnight_hr_min,
            "overnight_hr_max": overnight_hr_max,
            "overnight_stress_avg": overnight_stress_avg,
            "bb_change_overnight": sleep_data.get("bodyBatteryChange"),
        }
    except Exception as exc:
        LOGGER.warning("_fetch_sleep failed for %s: %s", today, exc)
        return {}


def _fetch_training_status(api, today):
    try:
        if hasattr(api, "get_training_status"):
            t_status = api.get_training_status(today)
            return {"training_status": get_safe(t_status, "mostRecentTerminatedTrainingStatus", "status")}
    except Exception:
        pass
    return {}


def _fetch_body_comp(api, today):
    try:
        body_comp = api.get_body_composition(today)
        if body_comp and "totalAverage" in body_comp:
            avg = body_comp["totalAverage"]
            w_g = avg.get("weight")
            m_g = avg.get("muscleMass")
            return {
                "weight":      round(w_g / 453.592, 1) if w_g else None,
                "muscle_mass": round(m_g / 453.592, 1) if m_g else None,
                "fat_pct":     avg.get("bodyFat"),
                "water_pct":   avg.get("bodyWater"),
            }
    except Exception:
        pass
    return {}


def _fetch_hrv(api, today):
    try:
        if hasattr(api, "get_hrv_data"):
            h = api.get_hrv_data(today)
        else:
            h = api.connectapi(f"/hrv-service/hrv/daily/{today}")
        raw_status = get_safe(h, "hrvSummary", "status")
        # API sometimes returns a numeric timestamp in status instead of a string label,
        # and returns the sentinel "NONE" while Garmin is still calibrating a baseline
        # (e.g. for ~1-2 weeks after a new watch is registered). Fall back to
        # feedbackPhrase in both cases (e.g. "HRV_BALANCED_3" -> "BALANCED",
        # "ONBOARDING_1" -> "ONBOARDING_1" — more useful than the bare "NONE").
        if (isinstance(raw_status, str) and not raw_status.lstrip("-").replace(".", "").isdigit()
                and raw_status.upper() not in ("NONE", "UNKNOWN")):
            hrv_status = raw_status
        else:
            fb = get_safe(h, "hrvSummary", "feedbackPhrase") or ""
            # feedbackPhrase looks like "HRV_BALANCED_3" — strip the trailing _N
            if fb and isinstance(fb, str):
                hrv_status = "_".join(fb.split("_")[1:-1]) if fb.count("_") >= 2 else fb
            else:
                hrv_status = raw_status if isinstance(raw_status, str) else None
        raw_hrv = get_safe(h, "hrvSummary", "weeklyAverage") or get_safe(h, "hrvSummary", "weeklyAvg")
        if raw_hrv is None:
            # weeklyAvg/baseline are null while a new device's HRV baseline is still
            # calibrating; lastNightAvg is already populated during that window, so use
            # it rather than showing no HRV data at all for 1-2 weeks after a watch swap.
            raw_hrv = get_safe(h, "hrvSummary", "lastNightAvg")
        def plausible(raw):
            if raw is None:
                return None
            v = float(raw)
            if v > 200:
                v = round(v / 100, 1)
            return v if 10 <= v <= 200 else None

        # hrv_avg is Garmin's 7-day average. One bad night barely moves it, so the
        # night itself is kept as well.
        hrv_avg = plausible(raw_hrv)
        hrv_last_night = plausible(get_safe(h, "hrvSummary", "lastNightAvg"))
        if hrv_status is None and hrv_avg is None:
            LOGGER.info(
                "_fetch_hrv: Garmin returned no hrvSummary for %s (watch likely lacks HRV support)",
                today,
            )
        return {"hrv_status": hrv_status, "hrv_avg": hrv_avg, "hrv_last_night": hrv_last_night}
    except Exception as exc:
        LOGGER.warning("_fetch_hrv failed for %s: %s", today, exc)
        return {}


def _fetch_hydration(api, today):
    try:
        fn = getattr(api, "get_hydration_data", None)
        hy = fn(today) if callable(fn) else None
        if hy:
            val = hy.get("valueInML")
            goal = hy.get("goalInML")
            return {
                "hydration_ml": round(val) if val is not None else None,
                "hydration_goal_ml": round(goal) if goal is not None else None,
            }
    except Exception as exc:
        LOGGER.warning("_fetch_hydration failed for %s: %s", today, exc)
    return {}


def _fetch_body_battery_events(api, today):
    """Naps aren't reflected anywhere in the daily user-summary totals, so pull them
    from the Body Battery events feed. SLEEP-type events just duplicate the overnight
    bodyBatteryChange already captured in _fetch_sleep, so only NAP events count here."""
    try:
        fn = getattr(api, "get_body_battery_events", None)
        events = fn(today) if callable(fn) else None
        if events is not None:
            naps = [e for e in events if get_safe(e, "event", "eventType") == "NAP"]
            gain = sum((get_safe(e, "event", "bodyBatteryImpact") or 0) for e in naps)
            return {"nap_bb_gain": gain if naps else None, "nap_count": len(naps)}
    except Exception as exc:
        LOGGER.warning("_fetch_body_battery_events failed for %s: %s", today, exc)
    return {}


def _fetch_training_readiness(api, today):
    try:
        fn = getattr(api, "get_training_readiness", None)
        tr_data = (fn(today) if callable(fn)
                   else api.connectapi(f"training-readiness/training-readiness/{today}"))
        v = (get_safe(tr_data, "trainingReadinessScore")
             or get_safe(tr_data, "score")
             or get_safe(tr_data, "trainingReadiness"))
        return {"training_readiness": int(v) if v is not None else None}
    except Exception:
        return {}


def _fetch_fitness_age(api):
    try:
        fn = getattr(api, "get_fitnessage_data", None)
        fa_data = (fn() if callable(fn)
                   else api.connectapi("fitnessstats-service/fitness/stats/fitnessAge"))
        v = (get_safe(fa_data, "fitnessAge")
             or get_safe(fa_data, "biologicalAge")
             or get_safe(fa_data, "chronologicalAge"))
        return {"fitness_age": int(v) if v is not None else None}
    except Exception:
        return {}


def _fetch_floors(api, today):
    try:
        fn = getattr(api, "get_floors", None)
        fl_data = fn(today) if callable(fn) else None
        if fl_data:
            v = (get_safe(fl_data, "floorCount")
                 or get_safe(fl_data, "floorsAscended")
                 or get_safe(fl_data, "totalFloors"))
            return {"floors_climbed": int(v) if v is not None else None}
    except Exception:
        pass
    return {}


def _fetch_intensity_mins(api, today):
    try:
        fn = getattr(api, "get_intensity_minutes_data", None)
        im_data = fn(today) if callable(fn) else None
        if im_data:
            mod = (get_safe(im_data, "moderateIntensityMinutes")
                   or get_safe(im_data, "moderateDuration"))
            vig = (get_safe(im_data, "vigorousIntensityMinutes")
                   or get_safe(im_data, "vigorousDuration"))
            return {
                "intensity_moderate": int(mod) if mod is not None else None,
                "intensity_vigorous":  int(vig) if vig is not None else None,
            }
    except Exception:
        pass
    return {}


def _fetch_race_predictions(api):
    try:
        fn = getattr(api, "get_race_predictions", None)
        rp_data = fn() if callable(fn) else None
        result = {}
        if rp_data:
            preds = rp_data if isinstance(rp_data, list) else rp_data.get("predictions", [])
            for pred in (preds or []):
                dist = pred.get("distance") or pred.get("racingDistance") or pred.get("distanceMeters", 0)
                t = pred.get("racingTime") or pred.get("time") or pred.get("predictedTime")
                if not (dist and t):
                    continue
                dist, t = float(dist), float(t)
                if 4900 <= dist <= 5100:
                    result["race_5k"] = int(t)
                elif 9900 <= dist <= 10100:
                    result["race_10k"] = int(t)
                elif 20000 <= dist <= 22000:
                    result["race_half"] = int(t)
                elif 41000 <= dist <= 43000:
                    result["race_full"] = int(t)
        return result
    except Exception:
        return {}


def _fetch_training_load(api, today):
    try:
        fn = getattr(api, "get_training_load", None)
        if callable(fn):
            tl_data = fn(today, today)
        else:
            tl_data = api.connectapi(f"metrics-service/metrics/trainingload/user/{today}", params={})
        if isinstance(tl_data, list) and tl_data:
            tl_data = tl_data[-1]
        if not isinstance(tl_data, dict):
            return {}
        atl = (get_safe(tl_data, "acuteTrainingLoad")
               or get_safe(tl_data, "acuteLoad")
               or get_safe(tl_data, "shortTermLoad"))
        ctl = (get_safe(tl_data, "chronicTrainingLoad")
               or get_safe(tl_data, "chronicLoad")
               or get_safe(tl_data, "longTermLoad"))
        tsb = get_safe(tl_data, "trainingStressBalance")
        if tsb is None and atl is not None and ctl is not None:
            try:
                tsb = round(float(ctl) - float(atl), 1)
            except Exception:
                pass
        aerobic_raw = (get_safe(tl_data, "aerobicLoadFraction")
                       or get_safe(tl_data, "aerobicContribution")
                       or get_safe(tl_data, "aerobicLoadPercent")
                       or get_safe(tl_data, "loadFocusAerobic"))
        tl_aerobic_pct = None
        if aerobic_raw is not None:
            v = float(aerobic_raw)
            tl_aerobic_pct = round(v * 100, 1) if v <= 1 else round(v, 1)
        return {"atl": atl, "ctl": ctl, "tsb": tsb, "tl_aerobic_pct": tl_aerobic_pct}
    except Exception:
        return {}


def _fetch_max_metrics(api, today):
    try:
        fn = getattr(api, "get_max_metrics", None)
        mx = (fn(today) if callable(fn)
              else api.connectapi(f"metrics-service/metrics/maxMetrics/{today}", params={}))
        vals = {}
        if isinstance(mx, dict):
            vals = mx.get("values") or mx
        elif isinstance(mx, list):
            for item in mx:
                if isinstance(item, dict):
                    cd = item.get("calendarDate") or item.get("date", "")
                    if cd == today:
                        vals = item.get("values") or item
                        break
            if not vals and mx:
                vals = mx[-1].get("values") or mx[-1] if isinstance(mx[-1], dict) else {}
        result = {}
        if isinstance(vals, dict):
            lt_hr_raw = vals.get("lactateThresholdHeartRate")
            if lt_hr_raw is not None:
                result["lt_hr"] = int(float(lt_hr_raw))
            lt_speed_mps = vals.get("lactateThresholdSpeed")
            if lt_speed_mps and float(lt_speed_mps) > 0:
                result["lt_pace"] = round(1000.0 / (float(lt_speed_mps) * 60.0), 2)
        return result
    except Exception:
        return {}


def main():
    ensure_folder(CSV_FILE)

    try:
        print("1. Loading tokens...")
        api = Garmin(os.getenv("GARMIN_EMAIL"), os.getenv("GARMIN_PASSWORD"))
        api.login(tokenstore=TOKEN_DIR)

        flt = load_activity_filter()

        now = datetime.now()
        today = now.date().isoformat()
        now_str = now.strftime("%H:%M:%S")
        print(f"2. Pulling data for {today} at {now_str} (parallel API calls)...")

        # 1) Core Biometrics
        try:
            user_stats = api.get_user_summary(today)
            rhr = get_safe(user_stats, "restingHeartRate")
            min_hr = get_safe(user_stats, "minHeartRate")
            max_hr = get_safe(user_stats, "maxHeartRate")
            stress_avg = get_safe(user_stats, "averageStressLevel")
            
            # Body Battery
            body_battery = get_safe(user_stats, "bodyBatteryMostRecentValue")
            if body_battery is None:
                body_battery = get_safe(user_stats, "bodyBatteryChargedValue")
            body_battery_high = get_safe(user_stats, "bodyBatteryHighValue") or get_safe(user_stats, "bodyBatteryHighestValue")
            body_battery_low = get_safe(user_stats, "bodyBatteryLowValue") or get_safe(user_stats, "bodyBatteryLowestValue")
            
            steps = get_safe(user_stats, "totalSteps")
            vo2_max = get_safe(user_stats, "vo2Max")
            
            # Improved Respiration / SpO2 logic
            spo2_avg = get_safe(user_stats, "averageSpO2")
            if spo2_avg is None:
                spo2_avg = get_safe(user_stats, "latestSpo2")

            respiration_avg = get_safe(user_stats, "averageRespirationValue")
            if respiration_avg is None:
                respiration_avg = get_safe(user_stats, "avgWakingRespirationValue")
            if respiration_avg is None:
                respiration_avg = get_safe(user_stats, "latestRespirationValue")

            cals_total = get_safe(user_stats, "totalKilocalories")
            cals_active = get_safe(user_stats, "activeKilocalories")
            step_goal = get_safe(user_stats, "dailyStepGoal")
            # Only populated if the user has an active weight/calorie goal set in
            # Garmin Connect — null otherwise. Try a couple of known field names
            # since Garmin's daily-summary payload has varied across API versions.
            cals_goal = (get_safe(user_stats, "netCalorieGoal")
                         or get_safe(user_stats, "calorieGoal")
                         or get_safe(user_stats, "dailyCalorieGoal"))
        except Exception:
            rhr = min_hr = max_hr = stress_avg = body_battery = body_battery_high = body_battery_low = steps = vo2_max = spo2_avg = respiration_avg = cals_total = cals_active = step_goal = cals_goal = None

        # --- FALLBACKS FOR PARTIAL DAY ---
        if steps is None:
            try:
                steps_data = api.get_steps_data(today)
                if steps_data and isinstance(steps_data, list):
                    current_steps = 0
                    for item in steps_data:
                        if "steps" in item:
                            current_steps += item["steps"]
                    steps = current_steps
            except Exception:
                pass

        if min_hr is None or max_hr is None:
            try:
                hr_data = api.get_heart_rates(today)
                if hr_data and "heartRateValues" in hr_data:
                    valid_hrs = [x[1] for x in hr_data["heartRateValues"] if x[1] is not None]
                    if valid_hrs:
                        if min_hr is None:
                            min_hr = min(valid_hrs)
                        if max_hr is None:
                            max_hr = max(valid_hrs)
            except Exception:
                pass

        if stress_avg is None:
            try:
                stress_data = api.get_stress_data(today)
                if stress_data and "stressValuesArray" in stress_data:
                    valid_stress = [x[1] for x in stress_data["stressValuesArray"]
                                    if x[1] is not None and x[1] > 0]
                    if valid_stress:
                        stress_avg = int(sum(valid_stress) / len(valid_stress))
            except Exception:
                pass
        # ---------------------------------

        # 2–13) All remaining API calls fire in parallel
        print("3. Fetching supplementary metrics in parallel...")
        with ThreadPoolExecutor(max_workers=14) as executor:
            f_sleep     = executor.submit(_fetch_sleep,              api, today)
            f_ts        = executor.submit(_fetch_training_status,    api, today)
            f_bc        = executor.submit(_fetch_body_comp,          api, today)
            f_hrv       = executor.submit(_fetch_hrv,                api, today)
            f_tr        = executor.submit(_fetch_training_readiness, api, today)
            f_fa        = executor.submit(_fetch_fitness_age,        api)
            f_fl        = executor.submit(_fetch_floors,             api, today)
            f_im        = executor.submit(_fetch_intensity_mins,     api, today)
            f_rp        = executor.submit(_fetch_race_predictions,   api)
            f_tl        = executor.submit(_fetch_training_load,      api, today)
            f_mm        = executor.submit(_fetch_max_metrics,        api, today)
            f_acts      = executor.submit(build_activity_str,        api, today, flt)
            f_hy        = executor.submit(_fetch_hydration,          api, today)
            f_bbev      = executor.submit(_fetch_body_battery_events, api, today)

        sleep_r  = f_sleep.result()
        ts_r     = f_ts.result()
        bc_r     = f_bc.result()
        hrv_r    = f_hrv.result()
        tr_r     = f_tr.result()
        fa_r     = f_fa.result()
        fl_r     = f_fl.result()
        im_r     = f_im.result()
        rp_r     = f_rp.result()
        tl_r     = f_tl.result()
        mm_r     = f_mm.result()
        activity_str = f_acts.result()
        hy_r     = f_hy.result()
        bbev_r   = f_bbev.result()

        sleep_total        = sleep_r.get("sleep_total")
        sleep_deep         = sleep_r.get("sleep_deep")
        sleep_rem          = sleep_r.get("sleep_rem")
        sleep_light        = sleep_r.get("sleep_light")
        sleep_awake        = sleep_r.get("sleep_awake")
        sleep_score        = sleep_r.get("sleep_score")
        training_status    = ts_r.get("training_status")
        weight             = bc_r.get("weight")
        muscle_mass        = bc_r.get("muscle_mass")
        fat_pct            = bc_r.get("fat_pct")
        water_pct          = bc_r.get("water_pct")
        hrv_status         = hrv_r.get("hrv_status")
        hrv_avg            = hrv_r.get("hrv_avg")
        hrv_last_night     = hrv_r.get("hrv_last_night")
        training_readiness = tr_r.get("training_readiness")
        fitness_age        = fa_r.get("fitness_age")
        floors_climbed     = fl_r.get("floors_climbed")
        intensity_moderate = im_r.get("intensity_moderate")
        intensity_vigorous = im_r.get("intensity_vigorous")
        race_5k            = rp_r.get("race_5k")
        race_10k           = rp_r.get("race_10k")
        race_half          = rp_r.get("race_half")
        race_full          = rp_r.get("race_full")
        atl                = tl_r.get("atl")
        ctl                = tl_r.get("ctl")
        tsb                = tl_r.get("tsb")
        tl_aerobic_pct     = tl_r.get("tl_aerobic_pct")
        lt_hr              = mm_r.get("lt_hr")
        lt_pace            = mm_r.get("lt_pace")
        hydration_ml       = hy_r.get("hydration_ml")
        hydration_goal_ml  = hy_r.get("hydration_goal_ml")
        bb_change_overnight    = sleep_r.get("bb_change_overnight")
        overnight_hr_avg       = sleep_r.get("overnight_hr_avg")
        overnight_hr_min       = sleep_r.get("overnight_hr_min")
        overnight_hr_max       = sleep_r.get("overnight_hr_max")
        overnight_stress_avg   = sleep_r.get("overnight_stress_avg")
        nap_bb_gain        = bbev_r.get("nap_bb_gain")
        nap_count          = bbev_r.get("nap_count")

        new_row = [
            today, now_str,
            weight, muscle_mass, fat_pct, water_pct,
            sleep_total, sleep_deep, sleep_rem, sleep_light, sleep_awake, sleep_score,
            rhr, min_hr, max_hr, stress_avg,
            body_battery, body_battery_high, body_battery_low,
            respiration_avg, spo2_avg,
            vo2_max, training_status, hrv_status, hrv_avg,
            training_readiness, fitness_age,
            steps, step_goal, floors_climbed,
            cals_total, cals_active,
            intensity_moderate, intensity_vigorous,
            race_5k, race_10k, race_half, race_full,
            atl, ctl, tsb, tl_aerobic_pct,
            lt_hr, lt_pace,
            activity_str,
            cals_goal,
            hydration_ml, hydration_goal_ml,
            bb_change_overnight,
            overnight_hr_avg, overnight_hr_min, overnight_hr_max,
            overnight_stress_avg,
            nap_bb_gain, nap_count,
            hrv_last_night,
        ]

        # --- SMART SAVE: APPEND NEW ROW (and migrate schema if needed) ---
        rows = []
        file_exists = os.path.isfile(CSV_FILE)

        if file_exists:
            try:
                with open(CSV_FILE, mode="r", newline="", encoding="utf-8") as f:
                    reader = csv.reader(f)
                    all_data = list(reader)
                    
                    if all_data:
                        existing_headers = all_data[0]
                        existing_rows = all_data[1:]
                        
                        # Check for schema migration (missing Timestamp column)
                        if "Timestamp" not in existing_headers:
                            print("Migrating CSV schema: Adding 'Timestamp' column...")
                            # Inserting empty string at index 1 for all old rows
                            for r in existing_rows:
                                r.insert(1, "")
                        
                        # Pad old rows to match current header width
                        n_cols = len(HEADERS)
                        for r in existing_rows:
                            while len(r) < n_cols:
                                r.append("")

                        rows = existing_rows

            except Exception as e:
                print(f"Warning reading existing CSV: {e}")

        rows.append(new_row)
        # Optional: Sort by Date then Timestamp if desired, currently date sort is simple
        # rows.sort(key=lambda x: x[0]) 

        with open(CSV_FILE, mode="w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(HEADERS)
            writer.writerows(rows)

        print(f"SUCCESS: Saved data for {today} at {now_str} to {CSV_FILE}")

    except Exception as e:
        print(f"Global Error: {e}")


if __name__ == "__main__":
    main()
