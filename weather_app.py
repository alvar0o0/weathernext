#!/usr/bin/env python3
"""
WEATHER APP TUI — Modo Verano Chile Central (WeatherNext 3.0).
Interfaz CLI/TUI estética cyber inspirada en Omarchy (adaptable al tema activo en
~/.local/state/omarchy/current/theme/colors.toml), con matriz completa de 24 horas,
sparklines térmicos y soporte mobile-first (<50 columnas) y escritorio.
"""

import argparse
from datetime import date, datetime, timedelta
import sys

import polars as pl
from rich import box
from rich.console import Console
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

from summer_metrics import (
    SANTIAGO_TZ_OFFSET,
    analyze_fire_risk,
    analyze_heatwaves_day,
    analyze_night_sleep,
    analyze_renaca_beach,
    analyze_sport_windows,
    analyze_uv_proxy,
    calc_relative_humidity,
    calc_uv_approx,
    calc_vpd_kpa,
    detect_coastal_trough,
    ensure_local_columns,
    wind_dir_to_cardinal,
)
from tui_common import (
    DEFAULT_OMARCHY_PALETTE,
    PAL,
    PRESETS,
    SPARK_CHARS,
    SPANISH_MONTHS,
    SPANISH_WEEKDAYS,
    add_location_args,
    badge as _badge,
    create_console,
    filter_preset_df as _filter_preset_df,
    format_date_title,
    format_day_short,
    get_current_clt_time,
    load_omarchy_palette,
    load_wn3_parquet as _load_wn3_parquet,
    panel_title as _panel_title,
    print_header as _print_header_common,
    resolve_location_arg,
    resolve_preset_key,
    temp_color as _temp_color,
)

console = Console()


def load_wn3_parquet(parquet_path: str | None = None) -> tuple[pl.DataFrame, str]:
    """Carga el snapshot local de WeatherNext 3.0 Chile Central."""
    return _load_wn3_parquet(parquet_path=parquet_path, out_console=console)


def filter_preset_df(raw_df: pl.DataFrame, preset_key: str) -> tuple[pl.DataFrame, dict]:
    """Filtra el DataFrame WN3 por las coordenadas 5 km del preset."""
    return _filter_preset_df(raw_df, preset_key, out_console=console)


def select_target_date(df: pl.DataFrame, target_date_str: str | None) -> tuple[date, list[date]]:
    """Selecciona la fecha objetivo (hoy local si está en el rango, o primer día disponible)."""
    all_dates = sorted(df["fecha_local"].unique().to_list())
    if not all_dates:
        console.print(f"[bold {PAL['red']}]Error:[/] Dataset vacío.")
        sys.exit(1)

    now_local = get_current_clt_time().date()
    if target_date_str:
        try:
            d = datetime.strptime(target_date_str, "%Y-%m-%d").date()
            if d in all_dates:
                return d, all_dates
        except ValueError:
            pass

    if now_local in all_dates:
        today_rows = df.filter(pl.col("fecha_local") == now_local)
        if len(today_rows) >= 4:
            return now_local, all_dates
        idx = all_dates.index(now_local)
        if idx + 1 < len(all_dates):
            return all_dates[idx + 1], all_dates
    return all_dates[0], all_dates


def spark_glyph(val: float, v_min: float, v_max: float) -> str:
    """Devuelve un carácter de sparkline proporcional al rango."""
    span = max(0.5, v_max - v_min)
    norm = max(0.0, min(1.0, (val - v_min) / span))
    idx = min(len(SPARK_CHARS) - 1, int(round(norm * (len(SPARK_CHARS) - 1))))
    return SPARK_CHARS[idx]


def build_temp_sparkline(rows: list[dict]) -> Text:
    """Construye una curva visual 24h coloreada por temperatura."""
    if not rows:
        return Text("-", style=PAL["dim_fg"])
    vals = [float(r["temp_5km_p50_c"]) for r in rows]
    vmin, vmax = min(vals), max(vals)
    txt = Text()
    for v in vals:
        txt.append(spark_glyph(v, vmin, vmax), style=_temp_color(v))
    return txt


def sky_tag_short(tp_mm: float, im_p90: float, tcc: float | None, lcc: float | None, hour: int) -> tuple[str, str]:
    """Etiqueta textual técnica del estado del cielo."""
    if im_p90 >= 1.5 or tp_mm >= 1.0:
        return "LLUV", f"bold {PAL['blue']}"
    if im_p90 >= 0.3 or tp_mm >= 0.2:
        return "CHUB", f"bold {PAL['yellow']}"
    if hour < 7 or hour >= 20:
        if tcc is not None and tcc >= 60.0:
            return "NUBN", PAL["dim_fg"]
        return "DESP", PAL["blue"]
    if lcc is not None and lcc >= 65.0:
        return "VAG ", PAL["fg"]
    if tcc is not None and tcc >= 65.0:
        return "NUBL", PAL["fg"]
    if (tcc is not None and tcc >= 30.0) or (lcc is not None and lcc >= 20.0):
        return "PARC", PAL["cyan"]
    return "SOL ", f"bold {PAL['yellow']}"


def render_temp_bar(t_min: float, t_max: float, g_min: float, g_max: float, width: int = 12) -> Text:
    """Barra térmica horizontal cyber para tendencia en escritorio."""
    span = max(1.0, g_max - g_min)
    p0 = max(0.0, min(1.0, (t_min - g_min) / span))
    p1 = max(0.0, min(1.0, (t_max - g_min) / span))
    i0 = int(round(p0 * (width - 1)))
    i1 = max(i0, int(round(p1 * (width - 1))))
    bar = Text()
    for i in range(width):
        if i < i0 or i > i1:
            bar.append("─", style=PAL["muted"])
        else:
            tr = g_min + (i / max(1, width - 1)) * span
            bar.append("█", style=f"bold {_temp_color(tr)}")
    return bar


def _fire_color(level: str) -> str:
    if level == "BOTON ROJO" or "CRITICO" in level:
        return PAL["red"]
    if level == "ALTO":
        return PAL["orange"]
    if level == "MODERADO":
        return PAL["yellow"]
    return PAL["green"]


def _fire_short(level: str) -> str:
    if level == "BOTON ROJO":
        return "BOTON ROJO"
    if "CRITICO" in level:
        return "30-30-30"
    return level


def _sleep_color(cat: str) -> str:
    if cat == "NOCHE TROPICAL":
        return PAL["red"]
    if cat == "CALIDO":
        return PAL["orange"]
    if cat == "TEMPLADO":
        return PAL["cyan"]
    return PAL["green"]


def _beach_color(score: float) -> str:
    if score >= 8.5:
        return PAL["green"]
    if score >= 7.0:
        return PAL["cyan"]
    if score >= 5.5:
        return PAL["yellow"]
    if score >= 4.0:
        return PAL["orange"]
    return PAL["red"]


def _trough_color(status: str) -> str:
    if status == "DESPEJADO":
        return PAL["green"]
    if status == "SOL VELADO" or "QUIEBRA" in status:
        return PAL["cyan"]
    if status == "NUBOSO ALTO" or "PERSISTENTE" in status:
        return PAL["yellow"]
    return PAL["fg"]


def _print_header(preset_name: str, region: str, date_title: str, init_str: str, is_mobile: bool, subtitle: str):
    _print_header_common(console, preset_name, region, date_title, init_str, is_mobile, subtitle)


def _current_clt_hour(target_date: date) -> int | None:
    now_clt = get_current_clt_time()
    return now_clt.hour if now_clt.date() == target_date else None


def build_hourly_matrix_rows(
    df_loc: pl.DataFrame,
    target_date: date,
    target_date_str: str | None,
) -> tuple[list[dict[str, Any]], str, str]:
    """
    Construye las filas horarias para la matriz 24H:
    - Si target_date_str es None (vista actual): 24 horas continuas desde la hora actual (rolling 24h).
    - Si target_date_str está presente (fecha fija): 00:00 a 24:00 del día solicitado (incluyendo medianoche 24:00).
    Retorna (processed_rows, title_mobile, title_desktop).
    """
    df_loc = ensure_local_columns(df_loc)
    now_clt = get_current_clt_time()
    now_date = now_clt.date()
    now_h = now_clt.hour
    df_sorted = df_loc.sort(["fecha_local", "hora_local"])

    is_rolling = target_date_str is None

    if is_rolling:
        mask = (pl.col("fecha_local") > now_date) | ((pl.col("fecha_local") == now_date) & (pl.col("hora_local") >= now_h))
        matching = df_sorted.filter(mask)
        if len(matching) > 0:
            first_dt = matching["dt_local"][0]
            start_idx = df_sorted.filter(pl.col("dt_local") < first_dt).height
        else:
            start_idx = 0
        slice_df = df_sorted.slice(start_idx, 24)
        raw_rows = list(slice_df.iter_rows(named=True))

        multi_date = len(set(r["fecha_local"] for r in raw_rows)) > 1
        processed_rows: list[dict[str, Any]] = []
        for r in raw_rows:
            row_dict = dict(r)
            r_date = r["fecha_local"]
            h = int(r["hora_local"])
            is_cur = (r_date == now_date and h == now_h)
            mark = "▸" if is_cur else " "
            if multi_date:
                day_l = SPANISH_WEEKDAYS[r_date.weekday()][:1]
                day_n = SPANISH_WEEKDAYS[r_date.weekday()]
                row_dict["label_mobile"] = f"{mark}{day_l} {h:02d}h"
                row_dict["label_desktop"] = f"{mark}{day_n} {h:02d}:00"
            else:
                row_dict["label_mobile"] = f"{mark}{h:02d}h"
                row_dict["label_desktop"] = f"{mark}{h:02d}:00"
            row_dict["is_current"] = is_cur
            row_dict["eval_hour"] = h
            processed_rows.append(row_dict)

        title_mobile = f"MATRIX {len(processed_rows)}H • PROXIMAS 24H"
        title_desktop = f"MATRIX HORARIA {len(processed_rows)}H • PRÓXIMAS 24 HORAS"
        return processed_rows, title_mobile, title_desktop
    else:
        sub_d = df_sorted.filter(pl.col("fecha_local") == target_date)
        raw_rows = list(sub_d.iter_rows(named=True))

        # Agregar hora 24:00 si existe en el dataset (00:00 del día siguiente)
        next_mid = df_sorted.filter((pl.col("fecha_local") == target_date + timedelta(days=1)) & (pl.col("hora_local") == 0))
        if len(next_mid) > 0:
            mid_row = dict(next_mid.row(0, named=True))
            mid_row["display_hour"] = 24
            raw_rows.append(mid_row)

        date_title = format_date_title(target_date)
        processed_rows = []
        for r in raw_rows:
            row_dict = dict(r)
            r_date = r["fecha_local"]
            h_disp = int(row_dict.get("display_hour", row_dict["hora_local"]))
            h_eval = int(row_dict["hora_local"])
            is_cur = (r_date == now_date and h_disp == now_h)
            mark = "▸" if is_cur else " "
            row_dict["label_mobile"] = f"{mark}{h_disp:02d}h"
            row_dict["label_desktop"] = f"{mark}{h_disp:02d}:00"
            row_dict["is_current"] = is_cur
            row_dict["eval_hour"] = h_eval
            processed_rows.append(row_dict)

        title_mobile = f"MATRIX 24H • {date_title}"
        title_desktop = f"MATRIX HORARIA 24H • {date_title}"
        return processed_rows, title_mobile, title_desktop


# =============================================================================
# VISTA 1: URBAN / SANTIAGO DEFAULT (./weather)
# =============================================================================
def render_urban_view(raw_df: pl.DataFrame, init_str: str, preset_key: str, is_mobile: bool, target_date_str: str | None):
    df_loc, preset = filter_preset_df(raw_df, preset_key)
    target_date, _ = select_target_date(df_loc, target_date_str)
    sub_today = df_loc.filter(pl.col("fecha_local") == target_date).sort("hora_local")
    hr_rows = list(sub_today.iter_rows(named=True))

    hw = analyze_heatwaves_day(df_loc)
    nights = analyze_night_sleep(df_loc)
    uv = analyze_uv_proxy(sub_today)
    sport = analyze_sport_windows(sub_today)
    fire = analyze_fire_risk(sub_today)

    day_hw = hw["by_date"][target_date]
    night_info = nights["by_date"].get(target_date) or (nights["by_date"].get(target_date - timedelta(days=1)) if nights["nights"] else None)

    date_title = format_date_title(target_date)
    _print_header(preset["name"], preset["region"], date_title, init_str, is_mobile, subtitle="VERANO URBANO")

    spark = build_temp_sparkline(hr_rows)
    p90_txt = f" (P90 {day_hw['t_max_p90']:.1f}°)" if day_hw["t_max_p90"] is not None else ""
    hw_col = PAL["red"] if day_hw["in_heatwave"] else (PAL["yellow"] if day_hw["is_hot_day"] else PAL["green"])
    hw_lbl = day_hw["heatwave_status"].upper()

    term_txt = Text()
    term_txt.append("MAX ", style=PAL["dim_fg"])
    term_txt.append(f"{day_hw['t_max_p50']:.1f}°C", style=f"bold {_temp_color(day_hw['t_max_p50'])}")
    term_txt.append(f"{p90_txt}  ", style=PAL["dim_fg"])
    term_txt.append("MIN ", style=PAL["dim_fg"])
    term_txt.append(f"{day_hw['t_min_p50']:.1f}°C", style=f"bold {_temp_color(day_hw['t_min_p50'])}")
    term_txt.append(f"  @{day_hw['hora_peak_clt']:02d}h\n", style=PAL["cyan"])
    term_txt.append("DMC ", style=PAL["dim_fg"])
    term_txt.append_text(_badge(hw_lbl, hw_col, invert=day_hw["in_heatwave"]))
    term_txt.append(f"  {day_hw['consec_ge_30']}h>=30°", style=PAL["fg"])
    if day_hw["consec_ge_33"] > 0:
        term_txt.append(f" {day_hw['consec_ge_33']}h>=33°", style=PAL["red"])
    term_txt.append(f"\n24H ", style=PAL["dim_fg"])
    term_txt.append_text(spark)
    term_txt.append(f" ({day_hw['t_min_p50']:.0f}..{day_hw['t_max_p50']:.0f}°)", style=PAL["dim_fg"])

    sleep_txt = Text()
    if night_info:
        scol = _sleep_color(night_info["category"])
        sleep_txt.append("23H ", style=PAL["dim_fg"])
        sleep_txt.append(f"{night_info['t_bedtime']:.1f}°C", style=f"bold {PAL['fg']}")
        sleep_txt.append(" -> MIN ", style=PAL["dim_fg"])
        sleep_txt.append(f"{night_info['t_min_night']:.1f}°C  ", style=f"bold {_temp_color(night_info['t_min_night'])}")
        sleep_txt.append_text(_badge(night_info["category"], scol, invert=(night_info["category"] == "NOCHE TROPICAL")))
        if night_info["in_night_heatwave"]:
            sleep_txt.append(" [OLA NOC]", style=f"bold {PAL['red']}")
        sleep_txt.append(f"\nVENT ", style=PAL["dim_fg"])
        sleep_txt.append(f"{night_info['vent_window']}", style=PAL["cyan"])
        sleep_txt.append(f" • {night_info['wind_label']} ({night_info['night_wind_kmh']:.0f}k)", style=PAL["dim_fg"])
        if not is_mobile:
            sleep_txt.append(f"\nMETA ", style=PAL["dim_fg"])
            sleep_txt.append("Optimo <15°C min / <21°C 23h", style=PAL["dim_fg"])
    else:
        sleep_txt.append("Ventana nocturna incompleta", style=PAL["dim_fg"])

    uv_ext = uv["extreme_window"] or "Sin UV>=8"
    uv_col = PAL["red"] if uv["uv_peak"] >= 11 else (PAL["yellow"] if uv["uv_peak"] >= 8 else PAL["green"])
    sport_txt = Text()
    sport_txt.append("AM  ", style=PAL["dim_fg"])
    sport_txt.append(f"{sport['morning_window'] or 'Sin bloque <=23C'}\n", style=PAL["green"] if sport["morning_window"] else PAL["dim_fg"])
    sport_txt.append("PM  ", style=PAL["dim_fg"])
    sport_txt.append(f"{sport['evening_window'] or 'Sin bloque <=25C'}\n", style=PAL["cyan"] if sport["evening_window"] else PAL["dim_fg"])
    sport_txt.append("UV  ", style=PAL["dim_fg"])
    sport_txt.append(f"~{uv['uv_peak']} ", style=f"bold {uv_col}")
    sport_txt.append(f"({uv['ssrd_max_wm2']:.0f} W/m2 • {uv_ext})", style=PAL["dim_fg"])

    fcol = _fire_color(fire["level"])
    fire_txt = Text()
    fire_txt.append("LVL ", style=PAL["dim_fg"])
    fire_txt.append_text(_badge(_fire_short(fire["level"]), fcol, invert=("BOTON" in fire["level"] or "CRITICO" in fire["level"])))
    fire_txt.append(f"  30-30-30: {fire['hours_30_30_30']}h", style=PAL["fg"])
    if fire["puelche_detected"]:
        fire_txt.append(" [PUELCHE]", style=f"bold {PAL['red']}")
    fire_txt.append(f"\nHR  ", style=PAL["dim_fg"])
    fire_txt.append(f"{fire['hr_min_pct']:.0f}% min", style=PAL["fg"])
    fire_txt.append(f"  VPD ", style=PAL["dim_fg"])
    fire_txt.append(f"{fire['vpd_max_kpa']:.2f} kPa", style=PAL["yellow"] if fire["vpd_max_kpa"] >= 3.0 else PAL["fg"])
    if fire["no_night_recovery"]:
        fire_txt.append("  [NO RECUP]", style=f"bold {PAL['red']}")
    fire_txt.append(f"\nRAF ", style=PAL["dim_fg"])
    fire_txt.append(f"{fire['max_gust_10m_kmh']:.0f}k (10m) / {fire['max_gust_100m_kmh']:.0f}k (100m)", style=PAL["dim_fg"])

    if is_mobile:
        console.print(Panel(term_txt, title=_panel_title("01", "TERMICO 24H", PAL["yellow"]), title_align="left", border_style=PAL["muted"], box=box.SQUARE, padding=(0, 1)))
        console.print(Panel(sleep_txt, title=_panel_title("02", "NOCHE & SUENO", PAL["blue"]), title_align="left", border_style=PAL["muted"], box=box.SQUARE, padding=(0, 1)))
        console.print(Panel(sport_txt, title=_panel_title("03", "DEPORTE & UV", PAL["green"]), title_align="left", border_style=PAL["muted"], box=box.SQUARE, padding=(0, 1)))
        console.print(Panel(fire_txt, title=_panel_title("04", "INCENDIOS", fcol), title_align="left", border_style=fcol if fire["hours_30_30_30"] > 0 else PAL["muted"], box=box.SQUARE, padding=(0, 1)))
    else:
        g1 = Table.grid(expand=True, padding=(0, 1))
        g1.add_column(ratio=1)
        g1.add_column(ratio=1)
        g1.add_row(
            Panel(term_txt, title=_panel_title("01", "TERMICO DIURNO & CURVA 24H", PAL["yellow"]), title_align="left", border_style=PAL["muted"], box=box.SQUARE, padding=(0, 1)),
            Panel(sleep_txt, title=_panel_title("02", "NOCHE, SUENO & VENTILACION", PAL["blue"]), title_align="left", border_style=PAL["muted"], box=box.SQUARE, padding=(0, 1)),
        )
        g1.add_row(
            Panel(sport_txt, title=_panel_title("03", "DEPORTE & RADIACION UV", PAL["green"]), title_align="left", border_style=PAL["muted"], box=box.SQUARE, padding=(0, 1)),
            Panel(fire_txt, title=_panel_title("04", "RIESGO DE INCENDIOS", fcol), title_align="left", border_style=fcol if fire["hours_30_30_30"] > 0 else PAL["muted"], box=box.SQUARE, padding=(0, 1)),
        )
        console.print(g1)

    # Matrix 24H (rolling 24h o día fijo con 24:00)
    matrix_rows, title_mob, title_desk = build_hourly_matrix_rows(df_loc, target_date, target_date_str)
    t_vals = [float(r["temp_5km_p50_c"]) for r in matrix_rows]
    t_lo, t_hi = (min(t_vals), max(t_vals)) if t_vals else (10.0, 30.0)

    if is_mobile:
        ht = Table(box=None, header_style=f"bold {PAL['cyan']}", padding=(0, 1), pad_edge=False, expand=True)
        ht.add_column("Hr", width=6, no_wrap=True)
        ht.add_column("Ciel", width=4, no_wrap=True)
        ht.add_column("Temp", justify="right", width=5, no_wrap=True)
        ht.add_column("HR%", justify="right", width=4, no_wrap=True)
        ht.add_column("Vto/R", justify="right", width=7, no_wrap=True)
        ht.add_column("UV", justify="right", width=3, no_wrap=True)

        for r in matrix_rows:
            eval_h = r["eval_hour"]
            hr_style = f"bold {PAL['yellow']}" if r["is_current"] else PAL["fg"]
            sky, sky_st = sky_tag_short(r["tp_1h_mean_mm"], r["imerg_1h_p90_mm"], r.get("tcc_p50_pct"), r.get("lcc_p50_pct"), eval_h)
            t_c = float(r["temp_5km_p50_c"])
            td_c = float(r["dewpoint_2m_p50_c"]) if r.get("dewpoint_2m_p50_c") is not None else (t_c - 12.0)
            hr_pct = int(round(calc_relative_humidity(t_c, td_c)))
            uv_h = calc_uv_approx(float(r.get("ssrd_1h_p50_wm2") or 0.0))
            uv_txt = Text("-" if (eval_h < 7 or eval_h >= 21) and uv_h == 0 else str(uv_h), style=PAL["red"] if uv_h >= 8 else (PAL["yellow"] if uv_h >= 6 else PAL["dim_fg"]))
            t_txt = Text(f"{t_c:.0f}°{spark_glyph(t_c, t_lo, t_hi)}", style=_temp_color(t_c))
            ht.add_row(
                Text(r["label_mobile"], style=hr_style),
                Text(sky, style=sky_st),
                t_txt,
                f"{hr_pct}%",
                f"{r['wind_10m_p50_kmh']:.0f}/{r['wind_10m_p90_kmh']:.0f}k",
                uv_txt,
            )
        console.print(Panel(ht, title=_panel_title("05", title_mob, PAL["cyan"]), title_align="left", border_style=PAL["muted"], box=box.SQUARE, padding=(0, 1)))
    else:
        ht = Table(box=box.SIMPLE, header_style=f"bold {PAL['cyan']}", padding=(0, 1), pad_edge=False, expand=True)
        ht.add_column("Hora", width=11, no_wrap=True)
        ht.add_column("Cielo", width=5, no_wrap=True)
        ht.add_column("T° 5km", justify="right", width=7, no_wrap=True)
        ht.add_column("Perfil", width=8, no_wrap=True)
        ht.add_column("HR%", justify="right", width=5, no_wrap=True)
        ht.add_column("VPD", justify="right", width=6, no_wrap=True)
        ht.add_column("Vto / Raf", justify="right", width=13, no_wrap=True)
        ht.add_column("Dir", justify="center", width=4, no_wrap=True)
        ht.add_column("SSRD / UV", justify="right", width=13, no_wrap=True)
        for r in matrix_rows:
            eval_h = r["eval_hour"]
            hr_style = f"bold {PAL['yellow']}" if r["is_current"] else PAL["fg"]
            sky, sky_st = sky_tag_short(r["tp_1h_mean_mm"], r["imerg_1h_p90_mm"], r.get("tcc_p50_pct"), r.get("lcc_p50_pct"), eval_h)
            t_c = float(r["temp_5km_p50_c"])
            td_c = float(r["dewpoint_2m_p50_c"]) if r.get("dewpoint_2m_p50_c") is not None else (t_c - 12.0)
            hr_pct = int(round(calc_relative_humidity(t_c, td_c)))
            vpd = calc_vpd_kpa(t_c, td_c)
            ssrd = float(r.get("ssrd_1h_p50_wm2") or 0.0)
            uv_h = calc_uv_approx(ssrd)
            dir_c = wind_dir_to_cardinal(r.get("wind_dir_10m_deg"))
            norm = (t_c - t_lo) / max(0.5, t_hi - t_lo)
            bar_n = max(1, int(round(norm * 6)))
            pbar = Text("█" * bar_n + "░" * (6 - bar_n), style=_temp_color(t_c))
            ht.add_row(
                Text(r["label_desktop"], style=hr_style),
                Text(sky, style=sky_st),
                Text(f"{t_c:.1f}°C", style=_temp_color(t_c)),
                pbar,
                f"{hr_pct}%",
                f"{vpd:.2f}",
                f"{r['wind_10m_p50_kmh']:.0f}/{r['wind_10m_p90_kmh']:.0f} km/h",
                dir_c,
                f"{ssrd:.0f}W (UV{uv_h})",
            )
        console.print(Panel(ht, title=_panel_title("05", title_desk, PAL["cyan"]), title_align="left", border_style=PAL["muted"], box=box.SQUARE, padding=(0, 1)))

    # Tendencia 7 días
    g_min = min(d["t_min_p50"] for d in hw["days"])
    g_max = max(d["t_max_p50"] for d in hw["days"])
    if is_mobile:
        tt = Table(box=None, header_style=f"bold {PAL['magenta']}", padding=(0, 1), pad_edge=False, expand=True)
        tt.add_column("Dia", width=6, no_wrap=True)
        tt.add_column("Min..Max", justify="center", width=9, no_wrap=True)
        tt.add_column("Noc", justify="center", width=5, no_wrap=True)
        tt.add_column("Estado", justify="right", width=11, no_wrap=True)
        for d_info in hw["days"]:
            d = d_info["date"]
            sub_d = df_loc.filter(pl.col("fecha_local") == d)
            f_d = analyze_fire_risk(sub_d)
            n_d = nights["by_date"].get(d)
            noc_str = f"{n_d['t_min_night']:.0f}°" if n_d else "-"
            if d_info["in_heatwave"]:
                st_txt = Text(f"OLA {d_info['heatwave_day_idx']}/{d_info['heatwave_streak_len']}", style=f"bold {PAL['red']}")
            elif f_d["hours_30_30_30"] > 0:
                st_txt = Text(_fire_short(f_d["level"]), style=f"bold {_fire_color(f_d['level'])}")
            elif d_info["is_hot_day"]:
                st_txt = Text("PICO", style=f"bold {PAL['yellow']}")
            else:
                st_txt = Text(_fire_short(f_d["level"]), style=_fire_color(f_d["level"]))
            tt.add_row(format_day_short(d), f"{d_info['t_min_p50']:.0f}..{d_info['t_max_p50']:.0f}°", noc_str, st_txt)
        console.print(Panel(tt, title=_panel_title("06", "TENDENCIA 7 DIAS", PAL["magenta"]), title_align="left", border_style=PAL["muted"], box=box.SQUARE, padding=(0, 1)))
    else:
        tt = Table(box=box.SIMPLE, header_style=f"bold {PAL['magenta']}", padding=(0, 1), pad_edge=False, expand=True)
        tt.add_column("Dia", width=8, no_wrap=True)
        tt.add_column("Min", justify="right", width=5, no_wrap=True)
        tt.add_column("Rango", justify="center", width=14, no_wrap=True)
        tt.add_column("Max", justify="left", width=6, no_wrap=True)
        tt.add_column("Sueno Noc", justify="center", width=16, no_wrap=True)
        tt.add_column("DMC / Incendio", justify="right", width=24, no_wrap=True)
        for d_info in hw["days"]:
            d = d_info["date"]
            sub_d = df_loc.filter(pl.col("fecha_local") == d)
            f_d = analyze_fire_risk(sub_d)
            n_d = nights["by_date"].get(d)
            noc_str = f"{n_d['t_min_night']:.0f}° {n_d['category'][:7]}" if n_d else "-"
            bar = render_temp_bar(d_info["t_min_p50"], d_info["t_max_p50"], g_min, g_max, width=12)
            tag = f"{d_info['heatwave_status']} | {_fire_short(f_d['level'])}"
            tt.add_row(format_day_short(d), f"{d_info['t_min_p50']:.0f}°", bar, f"{d_info['t_max_p50']:.0f}°", noc_str, tag)
        console.print(Panel(tt, title=_panel_title("06", "TENDENCIA 7 DIAS • OLAS DE CALOR, SUENO & INCENDIOS", PAL["magenta"]), title_align="left", border_style=PAL["muted"], box=box.SQUARE, padding=(0, 1)))


# =============================================================================
# VISTA 2: COSTA V REGION (--renaca / --vina / --concon)
# =============================================================================
def render_coast_view(raw_df: pl.DataFrame, init_str: str, preset_key: str, is_mobile: bool, target_date_str: str | None):
    df_loc, preset = filter_preset_df(raw_df, preset_key)
    target_date, all_dates = select_target_date(df_loc, target_date_str)
    sub_today = df_loc.filter(pl.col("fecha_local") == target_date).sort("hora_local")
    hr_rows = list(sub_today.iter_rows(named=True))

    beach = analyze_renaca_beach(sub_today)
    trough = detect_coastal_trough(sub_today)
    uv = analyze_uv_proxy(sub_today)
    date_title = format_date_title(target_date)

    _print_header(preset["name"], preset["region"], date_title, init_str, is_mobile, subtitle="INDICE PLAYERO HUMBOLDT")

    sc = beach["score"]
    bcol = _beach_color(sc)
    tcol = _trough_color(trough["status"])
    filled = int(round(sc))
    bar_str = "█" * filled + "░" * (10 - filled)
    pen = beach["penalties"]

    t_min = float(sub_today["temp_5km_p50_c"].min())
    t_max = float(sub_today["temp_5km_p50_c"].max())
    if trough["clearing_hour"] is not None:
        clear_suffix = f" (Despeja ~{trough['clearing_hour']:02d}h)"
    elif trough["status"] in ("DESPEJADO", "SOL VELADO", "NUBOSO ALTO"):
        clear_suffix = ""
    else:
        clear_suffix = " (Sin quiebre claro)"
    win_txt = beach["best_window"]["label"] if beach["best_window"] else "Sin ventana >=3h"
    spark = build_temp_sparkline(hr_rows)

    idx_card = Text()
    idx_card.append("SCORE  ", style=PAL["dim_fg"])
    idx_card.append(f"{sc:.1f}/10 ", style=f"bold {bcol}")
    idx_card.append_text(_badge(beach["label"], bcol, invert=(sc >= 7.5)))
    idx_card.append(f"\n[{bar_str}] ", style=bcol)
    idx_card.append(f"T-{pen['temp']:.1f} V-{pen['wind']:.1f} N-{pen['cloud']:.1f} L-{pen['rain']:.1f}\n", style=PAL["dim_fg"])
    idx_card.append("BLOQUE ", style=PAL["dim_fg"])
    idx_card.append(f"{win_txt}\n", style=PAL["cyan"])
    idx_card.append("24H T° ", style=PAL["dim_fg"])
    idx_card.append_text(spark)
    idx_card.append(f" ({t_min:.0f}..{t_max:.0f}°)", style=PAL["dim_fg"])

    vag_card = Text()
    vag_card.append("VAGUADA ", style=PAL["dim_fg"])
    vag_card.append_text(_badge(trough["status"], tcol))
    vag_card.append(f"{clear_suffix}\n", style=PAL["fg"])
    tcc_pm = trough.get("tcc_pm_pct", trough["lcc_pm_pct"])
    if is_mobile:
        vag_card.append("NUB     ", style=PAL["dim_fg"])
        vag_card.append(f"LCC {trough['lcc_am_pct']:.0f}->{trough['lcc_pm_pct']:.0f}% TCC {tcc_pm:.0f}% ", style=PAL["fg"])
        vag_card.append(f"FDIR {trough['fdir_pm_wm2']:.0f}W\n", style=PAL["dim_fg"])
    else:
        vag_card.append("NUB     ", style=PAL["dim_fg"])
        vag_card.append(
            f"LCC {trough['lcc_am_pct']:.0f}->{trough['lcc_pm_pct']:.0f}% • TCC {tcc_pm:.0f}% • ",
            style=PAL["fg"],
        )
        vag_card.append(f"FDIR {trough['fdir_pm_wm2']:.0f} W/m2\n", style=PAL["dim_fg"])
    vag_card.append("SURADA  ", style=PAL["dim_fg"])
    vag_card.append(f"{beach['surada_text']}  •  ", style=PAL["yellow"] if beach["surada_from_hour"] else PAL["dim_fg"])
    vag_card.append(f"UV ~{uv['uv_peak']}", style=PAL["red"] if uv["uv_peak"] >= 8 else PAL["green"])
    if not is_mobile:
        vag_card.append(f"\nMAR/HR  ", style=PAL["dim_fg"])
        vag_card.append(f"HR media {trough['hr_day_mean_pct']:.0f}% • ΔP6h {trough['delta_p_6h']:+.1f} hPa", style=PAL["dim_fg"])

    if is_mobile:
        console.print(Panel(idx_card, title=_panel_title("01", "INDICE PLAYA HUMBOLDT", bcol), title_align="left", border_style=PAL["muted"], box=box.SQUARE, padding=(0, 1)))
        console.print(Panel(vag_card, title=_panel_title("02", "VAGUADA & SURADA", tcol), title_align="left", border_style=PAL["muted"], box=box.SQUARE, padding=(0, 1)))
    else:
        g = Table.grid(expand=True, padding=(0, 1))
        g.add_column(ratio=1)
        g.add_column(ratio=1)
        g.add_row(
            Panel(idx_card, title=_panel_title("01", "INDICE PLAYERO RENACA / HUMBOLDT", bcol), title_align="left", border_style=PAL["muted"], box=box.SQUARE, padding=(0, 1)),
            Panel(vag_card, title=_panel_title("02", "VAGUADA COSTERA & SURADA", tcol), title_align="left", border_style=PAL["muted"], box=box.SQUARE, padding=(0, 1)),
        )
        console.print(g)

    # Matrix completa 24 horas (rolling 24h o día fijo con 24:00; Score playa activo en 10:00-19:00)
    matrix_rows, title_mob, title_desk = build_hourly_matrix_rows(df_loc, target_date, target_date_str)
    t_vals = [float(r["temp_5km_p50_c"]) for r in matrix_rows]
    t_lo, t_hi = (min(t_vals), max(t_vals)) if t_vals else (14.0, 24.0)

    if is_mobile:
        ht = Table(box=None, header_style=f"bold {PAL['cyan']}", padding=(0, 1), pad_edge=False, expand=True)
        ht.add_column("Hr", width=6, no_wrap=True)
        ht.add_column("Ciel", width=4, no_wrap=True)
        ht.add_column("Temp", justify="right", width=5, no_wrap=True)
        ht.add_column("LCC%", justify="right", width=4, no_wrap=True)
        ht.add_column("Vto/R", justify="right", width=7, no_wrap=True)
        ht.add_column("Idx", justify="right", width=4, no_wrap=True)

        for r in matrix_rows:
            eval_h = r["eval_hour"]
            hr_style = f"bold {PAL['yellow']}" if r["is_current"] else PAL["fg"]
            sky, sky_st = sky_tag_short(r["tp_1h_mean_mm"], r["imerg_1h_p90_mm"], r.get("tcc_p50_pct"), r.get("lcc_p50_pct"), eval_h)
            t_c = float(r["temp_5km_p50_c"])
            lcc_v = r.get("lcc_p50_pct")
            lcc_s = f"{lcc_v:.0f}%" if lcc_v is not None else "-"
            h_eval = beach["hourly"].get(eval_h) if 10 <= eval_h <= 19 else None
            idx_txt = Text(f"{h_eval['score']:.1f}", style=f"bold {_beach_color(h_eval['score'])}") if h_eval else Text(" - ", style=PAL["dim_fg"])
            ht.add_row(
                Text(r["label_mobile"], style=hr_style),
                Text(sky, style=sky_st),
                Text(f"{t_c:.0f}°{spark_glyph(t_c, t_lo, t_hi)}", style=_temp_color(t_c)),
                lcc_s,
                f"{r['wind_10m_p50_kmh']:.0f}/{r['wind_10m_p90_kmh']:.0f}k",
                idx_txt,
            )
        console.print(Panel(ht, title=_panel_title("03", title_mob.replace("MATRIX", "MATRIX COSTA"), PAL["cyan"]), title_align="left", border_style=PAL["muted"], box=box.SQUARE, padding=(0, 1)))
    else:
        ht = Table(box=box.SIMPLE, header_style=f"bold {PAL['cyan']}", padding=(0, 1), pad_edge=False, expand=True)
        ht.add_column("Hora", width=11, no_wrap=True)
        ht.add_column("Cielo", width=5, no_wrap=True)
        ht.add_column("T° 5km", justify="right", width=7, no_wrap=True)
        ht.add_column("HR%", justify="right", width=5, no_wrap=True)
        ht.add_column("LCC%", justify="right", width=6, no_wrap=True)
        ht.add_column("FDIR", justify="right", width=7, no_wrap=True)
        ht.add_column("Vto / Raf", justify="right", width=13, no_wrap=True)
        ht.add_column("Dir", justify="center", width=4, no_wrap=True)
        ht.add_column("Score Playa", justify="right", width=16, no_wrap=True)
        for r in matrix_rows:
            eval_h = r["eval_hour"]
            hr_style = f"bold {PAL['yellow']}" if r["is_current"] else PAL["fg"]
            sky, sky_st = sky_tag_short(r["tp_1h_mean_mm"], r["imerg_1h_p90_mm"], r.get("tcc_p50_pct"), r.get("lcc_p50_pct"), eval_h)
            t_c = float(r["temp_5km_p50_c"])
            td_c = float(r["dewpoint_2m_p50_c"]) if r.get("dewpoint_2m_p50_c") is not None else (t_c - 6.0)
            hr_pct = int(round(calc_relative_humidity(t_c, td_c)))
            lcc_v = r.get("lcc_p50_pct")
            lcc_s = f"{lcc_v:.0f}%" if lcc_v is not None else "-"
            fdir = float(r.get("fdir_1h_p50_wm2") or 0.0)
            dir_c = wind_dir_to_cardinal(r.get("wind_dir_10m_deg"))
            h_eval = beach["hourly"].get(eval_h) if 10 <= eval_h <= 19 else None
            if h_eval:
                idx_txt = Text(f"{h_eval['score']:.1f}/10 {h_eval['label'][:7]}", style=f"bold {_beach_color(h_eval['score'])}")
            else:
                idx_txt = Text("fuera sol (-)", style=PAL["dim_fg"])
            ht.add_row(
                Text(r["label_desktop"], style=hr_style),
                Text(sky, style=sky_st),
                Text(f"{t_c:.1f}°C", style=_temp_color(t_c)),
                f"{hr_pct}%",
                lcc_s,
                f"{fdir:.0f}W",
                f"{r['wind_10m_p50_kmh']:.0f}/{r['wind_10m_p90_kmh']:.0f} km/h",
                dir_c,
                idx_txt,
            )
        console.print(Panel(ht, title=_panel_title("03", title_desk.replace("MATRIX HORARIA", "MATRIX COSTA"), PAL["cyan"]), title_align="left", border_style=PAL["muted"], box=box.SQUARE, padding=(0, 1)))

    # Tendencia 7 días costa
    tt = Table(
        box=None if is_mobile else box.SIMPLE,
        header_style=f"bold {PAL['magenta']}",
        padding=(0, 1),
        pad_edge=False,
        expand=True,
    )
    tt.add_column("Dia", width=6 if is_mobile else 9, no_wrap=True)
    tt.add_column("T°", justify="center", width=8 if is_mobile else 11, no_wrap=True)
    tt.add_column("Vaguada", justify="left", width=11 if is_mobile else 26, no_wrap=True)
    tt.add_column("Idx", justify="right", width=5 if is_mobile else 15, no_wrap=True)

    for d in all_dates:
        sub_d = df_loc.filter(pl.col("fecha_local") == d)
        b_d = analyze_renaca_beach(sub_d)
        v_d = detect_coastal_trough(sub_d)
        d_tmin = float(sub_d["temp_5km_p50_c"].min())
        d_tmax = float(sub_d["temp_5km_p50_c"].max())
        vag_str = v_d["short_tag"] if is_mobile else (
            f"{v_d['status']} ({v_d['clearing_hour']:02d}h)" if v_d["clearing_hour"] else v_d["status"]
        )
        idx_str = f"{b_d['score']:.1f}" if is_mobile else f"{b_d['score']:.1f}/10 {b_d['label'][:7]}"
        tt.add_row(
            format_day_short(d),
            f"{d_tmin:.0f}..{d_tmax:.0f}°",
            Text(vag_str, style=_trough_color(v_d["status"])),
            Text(idx_str, style=f"bold {_beach_color(b_d['score'])}"),
        )
    console.print(Panel(tt, title=_panel_title("04", "TENDENCIA 7 DIAS COSTA", PAL["magenta"]), title_align="left", border_style=PAL["muted"], box=box.SQUARE, padding=(0, 1)))


# =============================================================================
# VISTA 3: INCENDIOS (--quilpue / --incendios)
# =============================================================================
def render_fire_view(raw_df: pl.DataFrame, init_str: str, focus_key: str, is_mobile: bool, target_date_str: str | None):
    focus_df, focus_preset = filter_preset_df(raw_df, focus_key)
    target_date, all_dates = select_target_date(focus_df, target_date_str)
    date_title = format_date_title(target_date)
    focus_day_df = focus_df.filter(pl.col("fecha_local") == target_date).sort("hora_local")
    hr_rows = list(focus_day_df.iter_rows(named=True))

    _print_header(focus_preset["name"], "Monitor Forestal Chile Central", date_title, init_str, is_mobile, subtitle="ALERTA INCENDIOS")

    monitor_keys = ["quilpue", "vina", "pie_andino", "casa"]
    if focus_key not in monitor_keys:
        monitor_keys.insert(0, focus_key)

    short_zone = {
        "quilpue": "Quilpue",
        "vina": "Vina/Sal",
        "pie_andino": "PieAndino",
        "casa": "Stgo/Nun",
        "concon": "Concon",
        "renaca": "Renaca",
    }

    mt = Table(
        box=None if is_mobile else box.SIMPLE,
        header_style=f"bold {PAL['red']}",
        padding=(0, 0 if is_mobile else 1),
        pad_edge=False,
        expand=True,
    )
    if is_mobile:
        mt.add_column("Zona", width=10, no_wrap=True)
        mt.add_column("Nivel", width=10, no_wrap=True)
        mt.add_column("30s", justify="right", width=3, no_wrap=True)
        mt.add_column("VPD", justify="right", width=4, no_wrap=True)
        mt.add_column("HRm/N", justify="right", width=7, no_wrap=True)
        mt.add_column("Raf", justify="right", width=4, no_wrap=True)
    else:
        mt.add_column("Zona", width=28, no_wrap=True)
        mt.add_column("Nivel Alerta", width=16, no_wrap=True)
        mt.add_column("30-30-30", justify="right", width=9, no_wrap=True)
        mt.add_column("VPD Max", justify="right", width=9, no_wrap=True)
        mt.add_column("HR Min/Noc", justify="right", width=12, no_wrap=True)
        mt.add_column("Raf 10/100m", justify="right", width=12, no_wrap=True)
        mt.add_column("Puelche", justify="center", width=8, no_wrap=True)

    focus_fire = None
    for mk in monitor_keys:
        df_m, p_m = filter_preset_df(raw_df, mk)
        sub_m = df_m.filter(pl.col("fecha_local") == target_date)
        if len(sub_m) == 0:
            continue
        f_m = analyze_fire_risk(sub_m)
        if mk == focus_key:
            focus_fire = f_m
        hr_noc = f"{f_m['hr_night_max_pct']:.0f}%" if f_m["hr_night_max_pct"] is not None else "-"
        fcol = _fire_color(f_m["level"])
        if is_mobile:
            z_lbl = f"▸{short_zone.get(mk, mk[:8])}" if mk == focus_key else f" {short_zone.get(mk, mk[:8])}"
            mt.add_row(
                Text(z_lbl, style=f"bold {PAL['yellow']}" if mk == focus_key else PAL["fg"]),
                Text(_fire_short(f_m["level"]), style=f"bold {fcol}"),
                f"{f_m['hours_30_30_30']}h",
                f"{f_m['vpd_max_kpa']:.1f}",
                f"{f_m['hr_min_pct']:.0f}/{hr_noc}",
                f"{f_m['max_gust_10m_kmh']:.0f}k",
            )
        else:
            puel = "SI" if f_m["puelche_detected"] else ("NO" if f_m["has_wind_vectors"] else "N/D")
            mt.add_row(
                f"{'▸ ' if mk == focus_key else '  '}{p_m['name']}",
                Text(f_m["level"], style=f"bold {fcol}"),
                f"{f_m['hours_30_30_30']}h",
                f"{f_m['vpd_max_kpa']:.2f} kPa",
                f"{f_m['hr_min_pct']:.0f}% / {hr_noc}",
                f"{f_m['max_gust_10m_kmh']:.0f}/{f_m['max_gust_100m_kmh']:.0f}k",
                Text(puel, style=f"bold {PAL['red']}" if puel == "SI" else PAL["dim_fg"]),
            )
    console.print(Panel(mt, title=_panel_title("01", f"MONITOR MULTIZONA • {date_title}", PAL["red"]), title_align="left", border_style=PAL["muted"], box=box.SQUARE, padding=(0, 1)))

    if focus_fire:
        fcol = _fire_color(focus_fire["level"])
        puel_txt = "ACTIVO (Este/NE < -2 m/s)" if focus_fire["puelche_detected"] else (
            "Sin componente Este seca" if focus_fire["has_wind_vectors"] else "Sin vector u/v"
        )
        noc_txt = f"{focus_fire['hr_night_max_pct']:.0f}% ({'SIN RECUP <45%' if focus_fire['no_night_recovery'] else 'Recupera OK'})" if focus_fire["hr_night_max_pct"] is not None else "-"
        det = Text()
        det.append("NIVEL   ", style=PAL["dim_fg"])
        det.append_text(_badge(focus_fire["level"], fcol, invert=("BOTON" in focus_fire["level"] or "CRITICO" in focus_fire["level"])))
        det.append(f"  30-30-30: {focus_fire['hours_30_30_30']}h\n", style=PAL["fg"])
        det.append("TERM/HR ", style=PAL["dim_fg"])
        det.append(f"{focus_fire['t_max_c']:.1f}°C / {focus_fire['hr_min_pct']:.0f}%  •  VPD {focus_fire['vpd_max_kpa']:.2f} kPa\n", style=PAL["fg"])
        det.append("HR NOC  ", style=PAL["dim_fg"])
        det.append(f"{noc_txt}\n", style=PAL["red"] if focus_fire["no_night_recovery"] else PAL["fg"])
        det.append("PUELCHE ", style=PAL["dim_fg"])
        det.append(puel_txt, style=PAL["red"] if focus_fire["puelche_detected"] else PAL["dim_fg"])
        ptitle = f"FOCO: {short_zone.get(focus_key, focus_key.upper())}" if is_mobile else f"DIAGNOSTICO FOCO: {focus_preset['name'].upper()}"
        console.print(Panel(det, title=_panel_title("02", ptitle, fcol), title_align="left", border_style=fcol if focus_fire["hours_30_30_30"] > 0 else PAL["muted"], box=box.SQUARE, padding=(0, 1)))

    # Matrix 24 horas del foco (rolling 24h o día fijo con 24:00)
    matrix_rows, title_mob, title_desk = build_hourly_matrix_rows(focus_df, target_date, target_date_str)
    fh_table = Table(
        box=None if is_mobile else box.SIMPLE,
        header_style=f"bold {PAL['cyan']}",
        padding=(0, 1),
        pad_edge=False,
        expand=True,
    )
    if is_mobile:
        fh_table.add_column("Hr", width=6, no_wrap=True)
        fh_table.add_column("T°", justify="right", width=4, no_wrap=True)
        fh_table.add_column("HR%", justify="right", width=4, no_wrap=True)
        fh_table.add_column("VPD", justify="right", width=4, no_wrap=True)
        fh_table.add_column("Vto/R", justify="right", width=7, no_wrap=True)
        fh_table.add_column("30s", justify="right", width=4, no_wrap=True)
    else:
        fh_table.add_column("Hora", width=11, no_wrap=True)
        fh_table.add_column("T° 5km", justify="right", width=7, no_wrap=True)
        fh_table.add_column("HR%", justify="right", width=5, no_wrap=True)
        fh_table.add_column("VPD kPa", justify="right", width=8, no_wrap=True)
        fh_table.add_column("Vto / Raf", justify="right", width=13, no_wrap=True)
        fh_table.add_column("Raf 100m", justify="right", width=9, no_wrap=True)
        fh_table.add_column("Dir", justify="center", width=4, no_wrap=True)
        fh_table.add_column("Regla 30-30-30", justify="right", width=14, no_wrap=True)

    for r in matrix_rows:
        hr_style = f"bold {PAL['yellow']}" if r["is_current"] else PAL["fg"]
        t_c = float(r["temp_5km_p50_c"])
        td_c = float(r["dewpoint_2m_p50_c"]) if r.get("dewpoint_2m_p50_c") is not None else (t_c - 12.0)
        hr_v = calc_relative_humidity(t_c, td_c)
        vpd_v = calc_vpd_kpa(t_c, td_c)
        w10 = float(r["wind_10m_p50_kmh"])
        g10 = float(r["wind_10m_p90_kmh"])
        g100 = float(r["wind_100m_p90_kmh"])
        is_30 = (t_c >= 30.0) and (hr_v <= 30.0) and (g10 >= 30.0 or w10 >= 20.0)
        tag_30 = Text("30s!", style=f"bold {PAL['red']}") if is_30 else (
            Text("warn", style=PAL["yellow"]) if (t_c >= 28.0 and hr_v <= 35.0) else Text(" -  ", style=PAL["dim_fg"])
        )
        if is_mobile:
            fh_table.add_row(
                Text(r["label_mobile"], style=hr_style),
                Text(f"{t_c:.0f}°", style=_temp_color(t_c)),
                f"{hr_v:.0f}%",
                f"{vpd_v:.1f}",
                f"{w10:.0f}/{g10:.0f}k",
                tag_30,
            )
        else:
            dir_c = wind_dir_to_cardinal(r.get("wind_dir_10m_deg"))
            tag_30_d = Text("CRITICO 30-30", style=f"bold {PAL['red']}") if is_30 else (
                Text("PRECAUCION", style=PAL["yellow"]) if (t_c >= 28.0 and hr_v <= 35.0) else Text("normal", style=PAL["dim_fg"])
            )
            fh_table.add_row(
                Text(r["label_desktop"], style=hr_style),
                Text(f"{t_c:.1f}°C", style=_temp_color(t_c)),
                f"{hr_v:.0f}%",
                f"{vpd_v:.2f}",
                f"{w10:.0f}/{g10:.0f} km/h",
                f"{g100:.0f} km/h",
                dir_c,
                tag_30_d,
            )
    t_title = title_mob.replace("MATRIX", "MATRIX INCENDIOS") if is_mobile else title_desk.replace("MATRIX HORARIA", "MATRIX INCENDIOS")
    console.print(Panel(fh_table, title=_panel_title("03", f"{t_title} • {short_zone.get(focus_key, focus_key)}", PAL["cyan"]), title_align="left", border_style=PAL["muted"], box=box.SQUARE, padding=(0, 1)))

    # Tendencia 7 días en el foco
    ft = Table(
        box=None if is_mobile else box.SIMPLE,
        header_style=f"bold {PAL['yellow']}",
        padding=(0, 0 if is_mobile else 1),
        pad_edge=False,
        expand=True,
    )
    ft.add_column("Dia", width=7 if is_mobile else 9, no_wrap=True)
    ft.add_column("Tmax", justify="right", width=5 if is_mobile else 7, no_wrap=True)
    ft.add_column("HRm", justify="right", width=4 if is_mobile else 6, no_wrap=True)
    ft.add_column("VPD", justify="right", width=5 if is_mobile else 8, no_wrap=True)
    ft.add_column("30s", justify="right", width=3 if is_mobile else 5, no_wrap=True)
    ft.add_column("Alerta", justify="right", width=11 if is_mobile else 18, no_wrap=True)

    for d in all_dates:
        sub_d = focus_df.filter(pl.col("fecha_local") == d)
        f_d = analyze_fire_risk(sub_d)
        al_str = _fire_short(f_d["level"]) if is_mobile else f_d["level"]
        ft.add_row(
            format_day_short(d),
            f"{f_d['t_max_c']:.0f}°",
            f"{f_d['hr_min_pct']:.0f}%",
            f"{f_d['vpd_max_kpa']:.1f}",
            f"{f_d['hours_30_30_30']}h",
            Text(al_str, style=f"bold {_fire_color(f_d['level'])}"),
        )
    console.print(Panel(ft, title=_panel_title("04", f"PROYECCION 7 DIAS • {short_zone.get(focus_key, focus_key)}", PAL["yellow"]), title_align="left", border_style=PAL["muted"], box=box.SQUARE, padding=(0, 1)))


# =============================================================================
# VISTA 4: COMPARATIVA 7 DIAS SANTIAGO vs RENACA (--escape / --costa)
# =============================================================================
def _compute_escape_verdict(stgo_tmax: float, stgo_night_min: float | None, in_hw: bool, beach: dict, trough: dict) -> tuple[str, str]:
    """Veredicto automático sobrio para planificar escapada Santiago -> Reñaca."""
    if trough["status"] == "NUBOSO ALTO" and beach["score"] < 7.0:
        return "NUBLADO", PAL["yellow"]
    if trough["status"] == "VAGUADA PERSISTENTE" or beach["penalties"]["cloud"] >= 3.0:
        return "VAGUADA", PAL["yellow"]
    if beach["surada_from_hour"] is not None and beach["score"] < 7.0:
        return "VIENTO", PAL["yellow"]
    if beach["score"] >= 7.5:
        if in_hw or stgo_tmax >= 30.0 or (stgo_night_min is not None and stgo_night_min >= 17.0):
            return "ESCAPAR", PAL["green"]
        return "PLAYA OK", PAL["cyan"]
    if beach["penalties"]["wind"] >= 1.8:
        return "VIENTO", PAL["yellow"]
    return "QUEDARSE", PAL["dim_fg"]


def render_escape_view(raw_df: pl.DataFrame, init_str: str, is_mobile: bool):
    df_stgo, _ = filter_preset_df(raw_df, "casa")
    df_ren, _ = filter_preset_df(raw_df, "renaca")

    hw_stgo = analyze_heatwaves_day(df_stgo)
    nights_stgo = analyze_night_sleep(df_stgo)

    all_dates = sorted(set(df_stgo["fecha_local"].unique().to_list()) & set(df_ren["fecha_local"].unique().to_list()))
    range_title = f"{format_day_short(all_dates[0])} - {format_day_short(all_dates[-1])}" if all_dates else "7 Dias"
    _print_header("Santiago vs Renaca", "Comparativa Costa-Interior 7d", range_title, init_str, is_mobile, subtitle="PLAN ESCAPE")

    if is_mobile:
        et = Table(box=None, header_style=f"bold {PAL['cyan']}", padding=(0, 1), pad_edge=False, expand=True)
        et.add_column("Dia", width=6, no_wrap=True)
        et.add_column("STGO", justify="center", width=6, no_wrap=True)
        et.add_column("RENACA", justify="left", width=17, no_wrap=True)
        et.add_column("Plan", justify="right", width=8, no_wrap=True)
    else:
        et = Table(box=box.SIMPLE, header_style=f"bold {PAL['cyan']}", padding=(0, 1), pad_edge=False, expand=True)
        et.add_column("Dia", width=7, no_wrap=True)
        et.add_column("STGO T/P90", justify="right", width=11, no_wrap=True)
        et.add_column("STGO Noche", justify="center", width=14, no_wrap=True)
        et.add_column("REN Mx", justify="right", width=7, no_wrap=True)
        et.add_column("Idx", justify="center", width=7, no_wrap=True)
        et.add_column("Vaguada Costera", justify="left", width=21, no_wrap=True)
        et.add_column("Surada", justify="center", width=9, no_wrap=True)
        et.add_column("Plan", justify="right", width=9, no_wrap=True)

    best_escape_day = None
    best_escape_score = -1.0

    for d in all_dates:
        s_day = hw_stgo["by_date"][d]
        n_day = nights_stgo["by_date"].get(d)
        n_min = n_day["t_min_night"] if n_day else None

        sub_ren = df_ren.filter(pl.col("fecha_local") == d)
        r_tmax = float(sub_ren["temp_5km_p50_c"].max())
        b_ren = analyze_renaca_beach(sub_ren)
        v_ren = detect_coastal_trough(sub_ren)
        plan, plan_col = _compute_escape_verdict(s_day["t_max_p50"], n_min, s_day["in_heatwave"], b_ren, v_ren)

        if plan in ("ESCAPAR", "PLAYA OK") and b_ren["score"] > best_escape_score:
            best_escape_score = b_ren["score"]
            best_escape_day = (d, b_ren, v_ren, s_day)

        if is_mobile:
            noc_s = f"{n_min:.0f}" if n_min is not None else "-"
            stgo_cell = f"{s_day['t_max_p50']:.0f}/{noc_s}°"
            vag_s = "Despej" if v_ren["short_tag"] == "Despejado" else v_ren["short_tag"][:8]
            ren_cell = f"{r_tmax:.0f}° {b_ren['score']:.1f} {vag_s}"
            et.add_row(
                format_day_short(d),
                stgo_cell,
                ren_cell,
                Text(plan, style=f"bold {plan_col}"),
            )
        else:
            p90_s = f"/{s_day['t_max_p90']:.0f}" if s_day["t_max_p90"] is not None else ""
            noc_s = f"{n_min:.0f}° ({n_day['category'][:6]})" if n_day else "-"
            vag_s = f"{v_ren['status'][:14]}" + (f" {v_ren['clearing_hour']:02d}h" if v_ren["clearing_hour"] else "")
            sur_s = f"desde {b_ren['surada_from_hour']:02d}h" if b_ren["surada_from_hour"] else "Calma"
            et.add_row(
                format_day_short(d),
                f"{s_day['t_max_p50']:.0f}{p90_s}°",
                noc_s,
                f"{r_tmax:.0f}°",
                Text(f"{b_ren['score']:.1f}/10", style=f"bold {_beach_color(b_ren['score'])}"),
                Text(vag_s, style=_trough_color(v_ren["status"])),
                sur_s,
                Text(plan, style=f"bold {plan_col}"),
            )
    console.print(Panel(et, title=_panel_title("01", "STGO vs RENACA • 7 DIAS", PAL["cyan"]), title_align="left", border_style=PAL["muted"], box=box.SQUARE, padding=(0, 1)))

    if best_escape_day:
        bd, bb, bv, bs = best_escape_day
        bw_txt = bb["best_window"]["label"] if bb["best_window"] else f"{bb['score']:.1f}/10"
        note = Text()
        note.append_text(_badge("MEJOR ESCAPE", PAL["green"], invert=True))
        note.append(f" {format_date_title(bd)} • Stgo {bs['t_max_p50']:.0f}° vs Renaca {bw_txt} ({bv['short_tag']})", style=PAL["fg"])
    else:
        note = Text("Sin ventana costera >= 7.5/10 en los proximos 7 dias.", style=PAL["yellow"])
    console.print(Panel(note, border_style=PAL["green"] if best_escape_day else PAL["yellow"], box=box.SQUARE, padding=(0, 1)))


def main():
    parser = argparse.ArgumentParser(description="Weather App TUI — Chile Central (WeatherNext 3.0)")
    parser.add_argument("--mobile", "-m", action="store_true", help="Formato optimizado para celular (<50 columnas)")
    parser.add_argument("--desktop", action="store_true", help="Formato amplio para escritorio (>=108 columnas)")
    parser.add_argument("--date", "-d", help="Fecha específica a consultar (YYYY-MM-DD)", default=None)
    parser.add_argument("--file", "-f", help="Ruta a un archivo Parquet específico", default=None)
    parser.add_argument("--fetch", action="store_true", help="Extraer corrida WN3 de 168h antes de mostrar")
    parser.add_argument("--force", action="store_true", help="Forzar re-descarga BQ aunque ya exista en disco")
    parser.add_argument("--source", choices=["bq", "zarr"], default=None, help="Backend de extracción: bq o zarr")

    # Vistas dedicadas
    parser.add_argument("--storm", action="store_true", help="Tablero sinóptico y topográfico WN3 (equivale a ./storm)")
    parser.add_argument("--hours", type=int, default=None, help="Número de horas para el cronograma en --storm (ej: 36, 48, 168)")
    parser.add_argument("--hourly", "-1", action="store_true", help="Mostrar cronograma hora a hora en --storm (default)")
    parser.add_argument("--3h", dest="step_3h", action="store_true", help="Agrupar cronograma en bloques de 3 horas en --storm")
    parser.add_argument("--escape", "--costa", dest="escape", action="store_true", help="Comparativa 7 días Santiago vs Reñaca")
    parser.add_argument("--incendios", action="store_true", help="Panel dedicado de riesgo de incendios forestales")

    # Ubicaciones Chile Central
    add_location_args(parser)

    args = parser.parse_args()

    if args.fetch:
        from query_weathernext3 import extract_weathernext3_entry
        extract_weathernext3_entry(hours=args.hours or 168, source=args.source, force=args.force)

    global console
    console, is_mobile = create_console(
        is_mobile=args.mobile,
        is_desktop=args.desktop,
        current_console=console,
    )

    raw_df, init_str = load_wn3_parquet(parquet_path=args.file)
    loc = resolve_location_arg(args)

    if args.storm:
        from storm_tui import render_storm_view
        render_storm_view(
            raw_df=raw_df,
            init_str=init_str,
            preset_key=loc,
            is_mobile=is_mobile,
            hours=args.hours,
            hourly=not args.step_3h,
            out_console=console,
        )
        return

    if args.escape:
        render_escape_view(raw_df, init_str, is_mobile=is_mobile)
        return

    if args.incendios or loc == "quilpue":
        focus = "quilpue" if (args.quilpue or loc == "casa") else loc
        render_fire_view(raw_df, init_str, focus_key=focus, is_mobile=is_mobile, target_date_str=args.date)
        return

    preset = PRESETS[resolve_preset_key(loc)]
    if preset["mode"] == "coast":
        render_coast_view(raw_df, init_str, preset_key=loc, is_mobile=is_mobile, target_date_str=args.date)
    else:
        render_urban_view(raw_df, init_str, preset_key=loc, is_mobile=is_mobile, target_date_str=args.date)


def display_weather_app(location_key: str = "casa", is_mobile: bool = True, target_date_str: str | None = None):
    """Punto de entrada programático para la App del Clima."""
    global console
    console, resolved_mobile = create_console(
        is_mobile=is_mobile,
        is_desktop=not is_mobile,
        current_console=console,
    )
    raw_df, init_str = load_wn3_parquet()
    loc = resolve_preset_key(location_key)
    preset = PRESETS[loc]
    if preset["mode"] == "fire":
        render_fire_view(raw_df, init_str, focus_key=loc, is_mobile=resolved_mobile, target_date_str=target_date_str)
    elif preset["mode"] == "coast":
        render_coast_view(raw_df, init_str, preset_key=loc, is_mobile=resolved_mobile, target_date_str=target_date_str)
    else:
        render_urban_view(raw_df, init_str, preset_key=loc, is_mobile=resolved_mobile, target_date_str=target_date_str)


if __name__ == "__main__":
    main()
