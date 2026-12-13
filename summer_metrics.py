"""
Motor Físico Puro del Modo Verano — Chile Central (WeatherNext 3.0).

Módulo determinista sin dependencias de UI/Rich. Recibe DataFrames de Polars
con el esquema WeatherNext 3.0 y calcula métricas operacionales para:
  A. Olas de Calor Diurnas (umbrales estacionales DMC Santiago)
  B. Olas de Calor Nocturnas & Índice de Sueño + Ventilación Natural
  C. Detector de Vaguada Costera y hora estimada de despeje
  D. Índice Playero Reñaca / Humboldt (1.0 a 10.0) + Mejor Ventana
  E. Riesgo de Incendios Forestales (30-30-30, VPD, HR nocturna, Puelche)
  F. Radiación Solar Extrema / Proxy UV
  G. Ventanas de Deporte / Aire Libre
"""

from datetime import date, timedelta
import math
from typing import Any

import polars as pl

SANTIAGO_TZ_OFFSET = timedelta(hours=-3)


def ensure_local_columns(df: pl.DataFrame, tz_offset: timedelta = SANTIAGO_TZ_OFFSET) -> pl.DataFrame:
    """Asegura columnas locales (dt_local, fecha_local, hora_local) ordenadas cronológicamente."""
    needed = {"dt_local", "fecha_local", "hora_local"}
    if not needed.issubset(set(df.columns)):
        df = df.with_columns([
            (pl.col("end_time") + tz_offset).alias("dt_local"),
            (pl.col("end_time") + tz_offset).dt.date().alias("fecha_local"),
            (pl.col("end_time") + tz_offset).dt.hour().alias("hora_local"),
        ])
    sort_col = "lead_time_hours" if "lead_time_hours" in df.columns else "dt_local"
    return df.sort(sort_col)


def calc_relative_humidity(temp_c: float, dewpoint_c: float) -> float:
    """Calcula humedad relativa (%) mediante Magnus-Tetens."""
    a = 17.625
    b = 243.04
    expo = (a * dewpoint_c) / (b + dewpoint_c) - (a * temp_c) / (b + temp_c)
    rh = 100.0 * math.exp(expo)
    return max(1.0, min(100.0, rh))


def calc_vpd_kpa(temp_c: float, dewpoint_c: float) -> float:
    """Calcula el Déficit de Presión de Vapor (VPD en kPa)."""
    es = 0.6108 * math.exp((17.27 * temp_c) / (temp_c + 237.3))
    ea = 0.6108 * math.exp((17.27 * dewpoint_c) / (dewpoint_c + 237.3))
    return max(0.0, es - ea)


def calc_uv_approx(ssrd_wm2: float) -> int:
    """Proxy UV calibrado para cielo despejado a 33°S en verano (tope 13)."""
    return min(13, round(max(0.0, ssrd_wm2) / 85.0))


def wind_dir_to_cardinal(deg: float | None) -> str:
    """Convierte dirección meteorológica (grados desde donde sopla) a punto cardinal."""
    if deg is None or math.isnan(deg):
        return "-"
    dirs = ["N", "NE", "E", "SE", "S", "SO", "O", "NO"]
    idx = int((deg + 22.5) // 45) % 8
    return dirs[idx]


def get_dmc_heatwave_threshold(day_date: date) -> float:
    """Retorna umbral estacional DMC (Santiago) en °C según mes."""
    if day_date.month in (12, 1, 2):
        return 33.0
    if day_date.month in (11, 3):
        return 31.5
    return 30.0


def _longest_true_run(flags: list[bool]) -> int:
    """Longitud máxima de horas consecutivas True."""
    best = 0
    cur = 0
    for f in flags:
        if f:
            cur += 1
            if cur > best:
                best = cur
        else:
            cur = 0
    return best


def _extract_row_dewpoint(row: dict[str, Any]) -> float:
    """Obtiene punto de rocío de la fila con fallback conservador si faltara columna."""
    td = row.get("dewpoint_2m_p50_c")
    if td is not None and not (isinstance(td, float) and math.isnan(td)):
        return float(td)
    return float(row["temp_5km_p50_c"]) - 12.0


# =============================================================================
# A. OLAS DE CALOR DIURNAS (SANTIAGO Y VALLES INTERIORES)
# =============================================================================
def analyze_heatwaves_day(df_loc: pl.DataFrame) -> dict[str, Any]:
    """
    Analiza temperaturas máximas diurnas, duración sobre 30/33°C y eventos
    de Ola de Calor (>= 3 días consecutivos >= umbral estacional DMC).
    """
    df = ensure_local_columns(df_loc)
    has_p90 = "temp_5km_p90_c" in df.columns
    dates = sorted(df["fecha_local"].unique().to_list())

    daily_list: list[dict[str, Any]] = []
    for d in dates:
        sub = df.filter(pl.col("fecha_local") == d).sort("hora_local")
        rows = list(sub.iter_rows(named=True))
        if not rows:
            continue

        peak_row = max(rows, key=lambda r: float(r["temp_5km_p50_c"]))
        t_max_p50 = round(float(peak_row["temp_5km_p50_c"]), 1)
        t_min_p50 = round(min(float(r["temp_5km_p50_c"]) for r in rows), 1)
        hora_peak = int(peak_row["hora_local"])

        t_max_p90 = None
        if has_p90:
            p90_vals = [float(r["temp_5km_p90_c"]) for r in rows if r.get("temp_5km_p90_c") is not None]
            if p90_vals:
                t_max_p90 = round(max(p90_vals), 1)

        consec_ge_30 = _longest_true_run([float(r["temp_5km_p50_c"]) >= 30.0 for r in rows])
        consec_ge_33 = _longest_true_run([float(r["temp_5km_p50_c"]) >= 33.0 for r in rows])
        threshold = get_dmc_heatwave_threshold(d)
        is_hot = t_max_p50 >= threshold

        daily_list.append({
            "date": d,
            "threshold_c": threshold,
            "t_max_p50": t_max_p50,
            "t_max_p90": t_max_p90,
            "t_min_p50": t_min_p50,
            "hora_peak_clt": hora_peak,
            "consec_ge_30": consec_ge_30,
            "consec_ge_33": consec_ge_33,
            "is_hot_day": is_hot,
            "in_heatwave": False,
            "heatwave_day_idx": 0,
            "heatwave_streak_len": 0,
            "heatwave_status": "Pico aislado" if is_hot else "Normal",
        })

    # Detectar rachas contiguas de >= 3 días calendario consecutivos
    runs: list[list[int]] = []
    current_run: list[int] = []
    for idx, item in enumerate(daily_list):
        if item["is_hot_day"]:
            if not current_run:
                current_run = [idx]
            else:
                prev_date = daily_list[current_run[-1]]["date"]
                if item["date"] == prev_date + timedelta(days=1):
                    current_run.append(idx)
                else:
                    runs.append(current_run)
                    current_run = [idx]
        else:
            if current_run:
                runs.append(current_run)
                current_run = []
    if current_run:
        runs.append(current_run)

    max_streak = 0
    has_heatwave = False
    for run in runs:
        n = len(run)
        if n >= 3:
            has_heatwave = True
            max_streak = max(max_streak, n)
            for pos, idx in enumerate(run, start=1):
                daily_list[idx]["in_heatwave"] = True
                daily_list[idx]["heatwave_day_idx"] = pos
                daily_list[idx]["heatwave_streak_len"] = n
                daily_list[idx]["heatwave_status"] = f"Dia {pos}/{n} Ola de Calor"

    by_date = {item["date"]: item for item in daily_list}
    return {
        "has_heatwave": has_heatwave,
        "max_streak": max_streak,
        "days": daily_list,
        "by_date": by_date,
    }


# =============================================================================
# B. OLAS DE CALOR NOCTURNAS & ÍNDICE DE SUEÑO (SANTIAGO)
# =============================================================================
def _classify_night_sleep(t_min_night: float, t_bedtime: float) -> str:
    """Clasifica confort nocturno según mínima de madrugada y temperatura a las 23:00."""
    if t_min_night >= 20.0 or t_bedtime >= 25.0:
        return "NOCHE TROPICAL"
    if t_min_night >= 17.0 or t_bedtime >= 23.0:
        return "CALIDO"
    if t_min_night < 15.0 and t_bedtime < 21.0:
        return "OPTIMO"
    return "TEMPLADO"


def analyze_night_sleep(df_loc: pl.DataFrame) -> dict[str, Any]:
    """
    Evalúa noches desde 22:00 CLT del día D hasta 07:00 CLT del día D+1:
    T_bedtime (23h), T_min_night (00-07h), clasificación, ola de calor nocturna
    y ventana de ventilación natural (T <= 22.0°C).
    """
    df = ensure_local_columns(df_loc)
    rows = list(df.iter_rows(named=True))

    # Agrupar en noches indexadas por la fecha D de inicio (22:00 D .. 07:00 D+1)
    nights_map: dict[date, list[dict[str, Any]]] = {}
    vent_map: dict[date, list[dict[str, Any]]] = {}

    for r in rows:
        d = r["fecha_local"]
        h = int(r["hora_local"])
        if h >= 22:
            nights_map.setdefault(d, []).append(r)
        elif h <= 7:
            nights_map.setdefault(d - timedelta(days=1), []).append(r)

        # Ventana extendida para ventilación natural (20:00 D .. 11:00 D+1)
        if h >= 20:
            vent_map.setdefault(d, []).append(r)
        elif h <= 11:
            vent_map.setdefault(d - timedelta(days=1), []).append(r)

    nights_list: list[dict[str, Any]] = []
    for night_d in sorted(nights_map.keys()):
        nrows = sorted(nights_map[night_d], key=lambda x: x["dt_local"])
        morning_rows = [
            r for r in nrows
            if r["fecha_local"] == night_d + timedelta(days=1) and 0 <= int(r["hora_local"]) <= 7
        ]
        if not morning_rows:
            continue

        t_min_night = round(min(float(r["temp_5km_p50_c"]) for r in morning_rows), 1)

        row_23 = [r for r in nrows if r["fecha_local"] == night_d and int(r["hora_local"]) == 23]
        if row_23:
            t_bedtime = round(float(row_23[0]["temp_5km_p50_c"]), 1)
        else:
            bed_cands = [
                float(r["temp_5km_p50_c"])
                for r in nrows
                if (r["fecha_local"] == night_d and int(r["hora_local"]) in (22, 23))
                or (r["fecha_local"] == night_d + timedelta(days=1) and int(r["hora_local"]) == 0)
            ]
            t_bedtime = round(sum(bed_cands) / len(bed_cands), 1) if bed_cands else t_min_night

        category = _classify_night_sleep(t_min_night, t_bedtime)
        night_wind_kmh = round(sum(float(r["wind_10m_p50_kmh"]) for r in nrows) / len(nrows), 1)
        wind_label = "Calma" if night_wind_kmh < 5.0 else "Brisa"

        # Ventana de ventilación natural (T <= 22.0°C)
        vrows = sorted(vent_map.get(night_d, []), key=lambda x: x["dt_local"])
        vent_start_h: int | None = None
        vent_end_h: int | None = None
        for vr in vrows:
            vh = int(vr["hora_local"])
            vd = vr["fecha_local"]
            vt = float(vr["temp_5km_p50_c"])
            if vent_start_h is None:
                if vt <= 22.0 and ((vd == night_d and vh >= 20) or (vd == night_d + timedelta(days=1) and vh <= 7)):
                    vent_start_h = vh
            else:
                if vd == night_d + timedelta(days=1) and vh >= 6 and vt > 22.0:
                    vent_end_h = vh
                    break

        if vent_start_h is None:
            vent_window = "Sin alivio (>22C)"
        elif vent_end_h is not None:
            vent_window = f"{vent_start_h:02d}:00-{vent_end_h:02d}:00"
        else:
            vent_window = f"{vent_start_h:02d}:00-11:00+"

        is_hot_night = (t_min_night >= 18.0) or (category == "NOCHE TROPICAL")
        nights_list.append({
            "night_date": night_d,
            "t_bedtime": t_bedtime,
            "t_min_night": t_min_night,
            "category": category,
            "is_hot_night": is_hot_night,
            "in_night_heatwave": False,
            "vent_start_h": vent_start_h,
            "vent_end_h": vent_end_h,
            "vent_window": vent_window,
            "night_wind_kmh": night_wind_kmh,
            "wind_label": wind_label,
        })

    # Ola de Calor Nocturna: >= 2 noches consecutivas en CALIDO alto (T_min >= 18.0) o NOCHE TROPICAL
    runs: list[list[int]] = []
    cur: list[int] = []
    for idx, nitem in enumerate(nights_list):
        if nitem["is_hot_night"]:
            if not cur or nitem["night_date"] == nights_list[cur[-1]]["night_date"] + timedelta(days=1):
                cur.append(idx)
            else:
                runs.append(cur)
                cur = [idx]
        else:
            if cur:
                runs.append(cur)
                cur = []
    if cur:
        runs.append(cur)

    has_night_heatwave = False
    for run in runs:
        if len(run) >= 2:
            has_night_heatwave = True
            for idx in run:
                nights_list[idx]["in_night_heatwave"] = True

    by_date = {item["night_date"]: item for item in nights_list}
    return {
        "has_night_heatwave": has_night_heatwave,
        "nights": nights_list,
        "by_date": by_date,
    }


# =============================================================================
# C. DETECTOR DE VAGUADA COSTERA (REÑACA / VIÑA / CONCÓN)
# =============================================================================
def _mean_col(rows: list[dict[str, Any]], col: str, default: float = 0.0) -> float:
    """Promedio de columna numérica ignorando None/NaN con fallback."""
    vals: list[float] = []
    for r in rows:
        v = r.get(col)
        if v is not None and not (isinstance(v, float) and math.isnan(v)):
            vals.append(float(v))
    return sum(vals) / len(vals) if vals else default


def _beach_score_label(score: float) -> str:
    """Etiqueta sobria canónica según puntaje del Índice Playero Humboldt."""
    if score >= 8.5:
        return "PLAYA OPTIMA"
    if score >= 7.0:
        return "BUENA PLAYA"
    if score >= 5.5:
        return "REGULAR (VIENTO/NUBES)"
    if score >= 4.0:
        return "FRESCO O VENTOSO"
    return "NO APTO PLAYA"


def detect_coastal_trough(df_day: pl.DataFrame) -> dict[str, Any]:
    """
    Evalúa nubosidad baja (lcc), nubosidad total (tcc), radiación directa (fdir),
    HR y ΔP/6h en ventana diurna 09:00–18:00 CLT para diagnosticar cielo costero
    (Vaguada Costera, Nuboso Alto, Sol Velado, Despejado) y hora de despeje.
    """
    df = ensure_local_columns(df_day)
    day_rows = [r for r in df.iter_rows(named=True) if 9 <= int(r["hora_local"]) <= 18]
    if not day_rows:
        day_rows = list(df.iter_rows(named=True))

    am_rows = [r for r in day_rows if 9 <= int(r["hora_local"]) <= 12]
    pm_rows = [r for r in day_rows if 13 <= int(r["hora_local"]) <= 18]
    pm_sust = [r for r in day_rows if 13 <= int(r["hora_local"]) <= 17]

    lcc_am = _mean_col(am_rows or day_rows, "lcc_p50_pct", 0.0)
    lcc_pm = _mean_col(pm_rows or day_rows, "lcc_p50_pct", 0.0)
    lcc_pm_sust = _mean_col(pm_sust or pm_rows or day_rows, "lcc_p50_pct", 0.0)
    tcc_am = _mean_col(am_rows or day_rows, "tcc_p50_pct", lcc_am)
    tcc_pm = _mean_col(pm_rows or day_rows, "tcc_p50_pct", lcc_pm)
    fdir_pm = _mean_col(pm_rows or day_rows, "fdir_1h_p50_wm2", 500.0)

    hrs = [calc_relative_humidity(float(r["temp_5km_p50_c"]), _extract_row_dewpoint(r)) for r in day_rows]
    hr_mean = round(sum(hrs) / len(hrs), 1) if hrs else 0.0

    # ΔP/6h típico entre mañana y tarde
    p_vals = [float(r["pressure_p50_hpa"]) for r in day_rows]
    delta_p_6h = round(p_vals[-1] - p_vals[0], 1) if len(p_vals) >= 2 else 0.0

    # Candidato de hora estimada de despeje entre 10:00 y 16:00
    raw_clearing_hour: int | None = None
    for r in sorted(day_rows, key=lambda x: int(x["hora_local"])):
        h = int(r["hora_local"])
        if 10 <= h <= 16:
            lcc_h = float(r.get("lcc_p50_pct") or 0.0)
            fdir_h = float(r.get("fdir_1h_p50_wm2") or 0.0)
            if lcc_h < 40.0 and fdir_h >= 350.0:
                raw_clearing_hour = h
                break

    clearing_hour: int | None = None
    if lcc_pm_sust >= 60.0 or (lcc_pm_sust >= 40.0 and fdir_pm < 250.0):
        status = "VAGUADA PERSISTENTE"
        short_tag = "VagPersist"
    elif lcc_am < 30.0 and lcc_pm < 30.0 and ((tcc_pm >= 75.0 and fdir_pm < 450.0) or fdir_pm < 250.0):
        status = "NUBOSO ALTO"
        short_tag = "NubAlto"
    elif lcc_am < 30.0 and lcc_pm < 30.0 and tcc_pm >= 70.0 and fdir_pm >= 450.0:
        status = "SOL VELADO"
        short_tag = "SolVelado"
    elif lcc_am < 30.0 and lcc_pm < 30.0 and tcc_pm < 70.0 and fdir_pm >= 450.0:
        status = "DESPEJADO"
        short_tag = "Despejado"
    elif lcc_am >= 50.0 and lcc_pm < 35.0 and fdir_pm >= 400.0:
        clearing_hour = raw_clearing_hour
        if clearing_hour is None:
            for r in sorted(day_rows, key=lambda x: int(x["hora_local"])):
                h = int(r["hora_local"])
                if 10 <= h <= 16 and float(r.get("lcc_p50_pct") or 0.0) < 40.0:
                    clearing_hour = h
                    break
        status = "VAGUADA MATINAL (QUIEBRA)"
        short_tag = f"Desp{clearing_hour:02d}h" if clearing_hour is not None else "Quiebra"
    else:
        status = "PARCIAL / VARIABLE"
        if lcc_am >= 50.0 and raw_clearing_hour is not None:
            clearing_hour = raw_clearing_hour
            short_tag = f"Parcial({clearing_hour:02d}h)"
        else:
            short_tag = "Parcial"

    return {
        "status": status,
        "short_tag": short_tag,
        "clearing_hour": clearing_hour,
        "lcc_am_pct": round(lcc_am, 1),
        "lcc_pm_pct": round(lcc_pm, 1),
        "tcc_am_pct": round(tcc_am, 1),
        "tcc_pm_pct": round(tcc_pm, 1),
        "fdir_pm_wm2": round(fdir_pm, 1),
        "hr_day_mean_pct": hr_mean,
        "delta_p_6h": delta_p_6h,
    }


# =============================================================================
# D. ÍNDICE PLAYERO REÑACA / HUMBOLDT (1.0 A 10.0)
# =============================================================================
def score_renaca_hour(
    temp_c: float,
    wind_10m_kmh: float,
    gust_10m_kmh: float,
    lcc_pct: float | None = None,
    tcc_pct: float | None = None,
    fdir_wm2: float | None = None,
    tp_mm: float = 0.0,
    imerg_p90_mm: float = 0.0,
) -> dict[str, Any]:
    """
    Calcula el Índice Playero Reñaca / Humboldt (1.0 a 10.0) calibrado para el
    Pacífico Sur con desglose explícito de deducciones (Temp, Vto, Nub, Lluvia).
    """
    # 1. Viento costero / Surada
    pen_wind = 0.0
    if wind_10m_kmh > 24.0 or gust_10m_kmh > 36.0:
        pen_wind = 3.2
    elif wind_10m_kmh > 18.0 or gust_10m_kmh > 28.0:
        pen_wind = 1.8
    elif wind_10m_kmh > 14.0 or gust_10m_kmh > 22.0:
        pen_wind = 0.8
    elif wind_10m_kmh > 12.0 or gust_10m_kmh > 20.0:
        pen_wind = 0.3

    # 2. Nubosidad baja / Radiación
    pen_cloud = 0.0
    lcc_val = lcc_pct if lcc_pct is not None else 0.0
    tcc_val = tcc_pct if tcc_pct is not None else 0.0
    if lcc_val >= 65.0 or (fdir_wm2 is not None and fdir_wm2 < 200.0):
        pen_cloud = 3.0
    elif lcc_val < 20.0 and tcc_val >= 70.0 and fdir_wm2 is not None and fdir_wm2 >= 500.0:
        pen_cloud = 0.4
    elif lcc_val >= 40.0 or tcc_val >= 70.0:
        pen_cloud = 1.5
    elif lcc_val >= 20.0 or tcc_val >= 40.0:
        pen_cloud = 0.4

    # 3. Temperatura (zona dulce 22.0 - 27.0°C en Reñaca)
    pen_temp = 0.0
    if temp_c < 18.0:
        pen_temp = 3.5 + (18.0 - temp_c) * 0.8
        if pen_wind >= 0.8 or pen_cloud >= 1.5:
            pen_temp += 0.4
    elif temp_c < 20.0:
        pen_temp = 1.8 + ((20.0 - temp_c) / 2.0) * 1.4
        if pen_wind >= 0.8 or pen_cloud >= 1.5:
            pen_temp += 0.4
    elif temp_c < 22.0:
        pen_temp = 0.6 + ((22.0 - temp_c) / 2.0) * 0.9
        if pen_wind >= 0.8 or pen_cloud >= 1.5:
            pen_temp += 0.4
    elif temp_c > 30.0:
        pen_temp = 0.5

    # 4. Precipitación
    pen_rain = 0.0
    if tp_mm >= 3.0 or imerg_p90_mm >= 4.0:
        pen_rain = 6.5
    elif tp_mm >= 1.0 or imerg_p90_mm >= 1.5:
        pen_rain = 4.5
    elif tp_mm >= 0.2 or imerg_p90_mm >= 0.5:
        pen_rain = 3.0

    pen_temp = round(pen_temp, 1)
    pen_wind = round(pen_wind, 1)
    pen_cloud = round(pen_cloud, 1)
    pen_rain = round(pen_rain, 1)

    raw_score = 10.0 - (pen_temp + pen_wind + pen_cloud + pen_rain)
    score = round(max(1.0, min(10.0, raw_score)), 1)
    label = _beach_score_label(score)

    return {
        "score": score,
        "label": label,
        "penalties": {
            "temp": pen_temp,
            "wind": pen_wind,
            "cloud": pen_cloud,
            "rain": pen_rain,
        },
    }


def analyze_renaca_beach(df_day: pl.DataFrame) -> dict[str, Any]:
    """
    Evalúa el día completo en la costa (10:00–19:00 CLT):
    score diario, desglose de penalizaciones, mejor sub-ventana continua (>=3h)
    y hora de entrada de la surada vespertina (>= 18 km/h entre 14:00 y 19:00).
    """
    df = ensure_local_columns(df_day)
    beach_rows = sorted(
        [r for r in df.iter_rows(named=True) if 10 <= int(r["hora_local"]) <= 19],
        key=lambda x: int(x["hora_local"]),
    )
    if not beach_rows:
        beach_rows = sorted(list(df.iter_rows(named=True)), key=lambda x: int(x["hora_local"]))

    hourly_items: list[dict[str, Any]] = []
    for r in beach_rows:
        res = score_renaca_hour(
            temp_c=float(r["temp_5km_p50_c"]),
            wind_10m_kmh=float(r["wind_10m_p50_kmh"]),
            gust_10m_kmh=float(r["wind_10m_p90_kmh"]),
            lcc_pct=r.get("lcc_p50_pct"),
            tcc_pct=r.get("tcc_p50_pct"),
            fdir_wm2=r.get("fdir_1h_p50_wm2"),
            tp_mm=float(r["tp_1h_mean_mm"]),
            imerg_p90_mm=float(r["imerg_1h_p90_mm"]),
        )
        hourly_items.append({
            "hora_local": int(r["hora_local"]),
            "score": res["score"],
            "label": res["label"],
            "penalties": res["penalties"],
        })

    # Agregado del día en horario playa (10:00-18:00 o filas disponibles)
    core_rows = [r for r in beach_rows if 10 <= int(r["hora_local"]) <= 18] or beach_rows
    avg_temp = sum(float(r["temp_5km_p50_c"]) for r in core_rows) / len(core_rows)
    avg_wind = sum(float(r["wind_10m_p50_kmh"]) for r in core_rows) / len(core_rows)
    max_gust = max(float(r["wind_10m_p90_kmh"]) for r in core_rows)
    lcc_vals = [float(r["lcc_p50_pct"]) for r in core_rows if r.get("lcc_p50_pct") is not None]
    tcc_vals = [float(r["tcc_p50_pct"]) for r in core_rows if r.get("tcc_p50_pct") is not None]
    fdir_vals = [float(r["fdir_1h_p50_wm2"]) for r in core_rows if r.get("fdir_1h_p50_wm2") is not None]
    peak_tp_1h = max(float(r.get("tp_1h_mean_mm") or 0.0) for r in core_rows)
    sum_tp = sum(float(r.get("tp_1h_mean_mm") or 0.0) for r in core_rows)
    max_im90 = max(float(r.get("imerg_1h_p90_mm") or 0.0) for r in core_rows)

    day_eval = score_renaca_hour(
        temp_c=avg_temp,
        wind_10m_kmh=avg_wind,
        gust_10m_kmh=max_gust,
        lcc_pct=(sum(lcc_vals) / len(lcc_vals)) if lcc_vals else None,
        tcc_pct=(sum(tcc_vals) / len(tcc_vals)) if tcc_vals else None,
        fdir_wm2=(sum(fdir_vals) / len(fdir_vals)) if fdir_vals else None,
        tp_mm=peak_tp_1h,
        imerg_p90_mm=max_im90,
    )

    # Guardrail para llovizna persistente prolongada real sin pico horario >= 0.2 mm/h
    if day_eval["penalties"]["rain"] == 0.0 and sum_tp >= 1.5:
        day_eval["penalties"]["rain"] = 1.5
        total_pen = sum(day_eval["penalties"].values())
        new_score = round(max(1.0, min(10.0, 10.0 - total_pen)), 1)
        day_eval["score"] = new_score
        day_eval["label"] = _beach_score_label(new_score)

    # Mejor sub-ventana continua de >= 3 horas dentro de 10:00-19:00
    best_window = None
    n_h = len(hourly_items)
    if n_h >= 3:
        best_avg = -1.0
        best_len = 0
        best_span = (0, 0)
        for i in range(n_h):
            for j in range(i + 3, n_h + 1):
                sub_items = hourly_items[i:j]
                # Verificar continuidad horaria
                contiguous = all(
                    sub_items[k]["hora_local"] == sub_items[k - 1]["hora_local"] + 1
                    for k in range(1, len(sub_items))
                )
                if not contiguous:
                    continue
                avg_s = round(sum(it["score"] for it in sub_items) / len(sub_items), 1)
                if (avg_s > best_avg) or (avg_s == best_avg and len(sub_items) > best_len):
                    best_avg = avg_s
                    best_len = len(sub_items)
                    best_span = (sub_items[0]["hora_local"], sub_items[-1]["hora_local"])
        if best_avg >= 0.0:
            best_window = {
                "start_hour": best_span[0],
                "end_hour": best_span[1],
                "avg_score": best_avg,
                "label": f"Optimo {best_span[0]:02d}:00-{best_span[1]:02d}:00 ({best_avg:.1f}/10)",
            }

    # Hora de entrada de la surada vespertina (>= 18 km/h entre 14:00 y 19:00)
    surada_from_hour: int | None = None
    for r in beach_rows:
        h = int(r["hora_local"])
        if 14 <= h <= 19 and float(r["wind_10m_p50_kmh"]) >= 18.0:
            surada_from_hour = h
            break

    return {
        "score": day_eval["score"],
        "label": day_eval["label"],
        "penalties": day_eval["penalties"],
        "best_window": best_window,
        "surada_from_hour": surada_from_hour,
        "surada_text": f"Surada desde {surada_from_hour:02d}:00" if surada_from_hour is not None else "Sin surada fuerte",
        "hourly": {it["hora_local"]: it for it in hourly_items},
    }


# =============================================================================
# E. ALERTAS DE CLIMA FAVORABLE PARA INCENDIOS FORESTALES
# =============================================================================
def analyze_fire_risk(df_day: pl.DataFrame) -> dict[str, Any]:
    """
    Calcula HR (Magnus-Tetens), VPD (kPa), horas en Regla 30-30-30,
    recuperación nocturna de humedad (00-07h) y flag Puelche/Raco (u < -2 m/s).
    """
    df = ensure_local_columns(df_day)
    rows = list(df.iter_rows(named=True))
    has_u = "wind_u_10m_p50" in df.columns

    hr_list: list[float] = []
    vpd_list: list[float] = []
    night_hrs: list[float] = []
    hours_30_30_30 = 0
    puelche = False

    t_max = max(float(r["temp_5km_p50_c"]) for r in rows)
    max_gust_10m = max(float(r["wind_10m_p90_kmh"]) for r in rows)
    max_gust_100m = max(float(r["wind_100m_p90_kmh"]) for r in rows)

    for r in rows:
        t_c = float(r["temp_5km_p50_c"])
        td_c = _extract_row_dewpoint(r)
        hr = calc_relative_humidity(t_c, td_c)
        vpd = calc_vpd_kpa(t_c, td_c)
        w10 = float(r["wind_10m_p50_kmh"])
        g10 = float(r["wind_10m_p90_kmh"])
        h_loc = int(r["hora_local"])

        hr_list.append(hr)
        vpd_list.append(vpd)
        if 0 <= h_loc <= 7:
            night_hrs.append(hr)

        if t_c >= 30.0 and hr <= 30.0 and (g10 >= 30.0 or w10 >= 20.0):
            hours_30_30_30 += 1

        if has_u and r.get("wind_u_10m_p50") is not None:
            u_ms = float(r["wind_u_10m_p50"])
            if u_ms < -2.0 and t_c >= 28.0 and hr <= 30.0:
                puelche = True

    hr_min = round(min(hr_list), 1) if hr_list else 0.0
    vpd_max = round(max(vpd_list), 2) if vpd_list else 0.0
    hr_night_max = round(max(night_hrs), 1) if night_hrs else None
    no_night_recovery = (hr_night_max is not None) and (hr_night_max < 45.0)

    if hours_30_30_30 >= 2 and (vpd_max >= 4.0 or max_gust_100m >= 45.0 or no_night_recovery or puelche):
        level = "BOTON ROJO"
    elif hours_30_30_30 >= 1:
        level = "CRITICO (30-30-30)"
    elif (t_max >= 30.0 and hr_min <= 30.0) or (vpd_max >= 3.0 and max_gust_10m >= 25.0):
        level = "ALTO"
    elif (t_max >= 28.0 and hr_min <= 35.0) or vpd_max >= 2.2:
        level = "MODERADO"
    else:
        level = "BAJO"

    return {
        "level": level,
        "t_max_c": round(t_max, 1),
        "hr_min_pct": hr_min,
        "vpd_max_kpa": vpd_max,
        "hours_30_30_30": hours_30_30_30,
        "hr_night_max_pct": hr_night_max,
        "no_night_recovery": no_night_recovery,
        "puelche_detected": puelche,
        "has_wind_vectors": has_u,
        "max_gust_10m_kmh": round(max_gust_10m, 1),
        "max_gust_100m_kmh": round(max_gust_100m, 1),
    }


# =============================================================================
# F. RADIACIÓN SOLAR EXTREMA / PROXY UV
# =============================================================================
def analyze_uv_proxy(df_day: pl.DataFrame) -> dict[str, Any]:
    """Calcula proxy UV horario y ventana de riesgo extremo (UV >= 8)."""
    df = ensure_local_columns(df_day)
    rows = sorted(list(df.iter_rows(named=True)), key=lambda x: int(x["hora_local"]))

    ssrd_max = 0.0
    uv_peak = 0
    extreme_hours: list[int] = []
    for r in rows:
        ssrd = float(r.get("ssrd_1h_p50_wm2") or 0.0)
        uv = calc_uv_approx(ssrd)
        if ssrd > ssrd_max:
            ssrd_max = ssrd
        if uv > uv_peak:
            uv_peak = uv
        if uv >= 8:
            extreme_hours.append(int(r["hora_local"]))

    if extreme_hours:
        ext_window = f"{extreme_hours[0]:02d}:00-{extreme_hours[-1]:02d}:00"
    else:
        ext_window = None

    return {
        "ssrd_max_wm2": round(ssrd_max, 1),
        "uv_peak": uv_peak,
        "extreme_hours": extreme_hours,
        "extreme_window": ext_window,
    }


# =============================================================================
# G. VENTANA DE DEPORTE / AIRE LIBRE (SANTIAGO)
# =============================================================================
def analyze_sport_windows(df_day: pl.DataFrame) -> dict[str, Any]:
    """
    Calcula ventanas recomendadas de deporte al aire libre:
    - Mañana (06:00-11:00 CLT): T <= 23.0°C y UV < 6
    - Tarde (18:00-22:00 CLT): primera hora con T <= 25.0°C y UV <= 3
    """
    df = ensure_local_columns(df_day)
    rows = sorted(list(df.iter_rows(named=True)), key=lambda x: int(x["hora_local"]))

    # Bloque mañana: rango continuo más largo en 06..11
    am_ok = [
        int(r["hora_local"])
        for r in rows
        if 6 <= int(r["hora_local"]) <= 11
        and float(r["temp_5km_p50_c"]) <= 23.0
        and calc_uv_approx(float(r.get("ssrd_1h_p50_wm2") or 0.0)) < 6
    ]
    best_am: list[int] = []
    cur_am: list[int] = []
    for h in am_ok:
        if not cur_am or h == cur_am[-1] + 1:
            cur_am.append(h)
        else:
            if len(cur_am) > len(best_am):
                best_am = cur_am
            cur_am = [h]
    if len(cur_am) > len(best_am):
        best_am = cur_am

    morning_window = f"{best_am[0]:02d}:00-{best_am[-1]:02d}:00" if best_am else None

    # Bloque tarde: primera hora en 18..22
    evening_start_h: int | None = None
    for r in rows:
        h = int(r["hora_local"])
        if 18 <= h <= 22:
            t_c = float(r["temp_5km_p50_c"])
            uv = calc_uv_approx(float(r.get("ssrd_1h_p50_wm2") or 0.0))
            if t_c <= 25.0 and uv <= 3:
                evening_start_h = h
                break

    evening_window = f"desde {evening_start_h:02d}:00" if evening_start_h is not None else None

    return {
        "morning_window": morning_window,
        "evening_start_hour": evening_start_h,
        "evening_window": evening_window,
    }
