#!/usr/bin/env python3
"""
WEATHERNEXT 3.0 — ANALIZADOR SINÓPTICO CHILE CENTRAL (Omarchy Cyber HUD).
Visualizador offline en terminal para snapshots Parquet de WeatherNext 3.0
(5 km / 10 km, paso 1h, 250 miembros), estandarizado al estilo y CLI de ./weather.
"""

import argparse
from datetime import datetime, timedelta

import polars as pl
from rich import box
from rich.console import Console
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

from tui_common import (
    PAL,
    PRESETS,
    SANTIAGO_TZ_OFFSET,
    SPANISH_WEEKDAYS,
    add_location_args,
    badge,
    create_console,
    filter_preset_df,
    format_date_title,
    get_current_clt_time,
    load_wn3_parquet,
    panel_title,
    print_header,
    render_rain_bar,
    resolve_location_arg,
    resolve_preset_key,
    temp_color,
)

console = Console()

BASIN_KEYS_MOBILE = [
    "poniente", "casa", "trabajo", "pie_andino", "maipo", "cordillera",
    "renaca", "vina", "concon", "quilpue", "rancagua",
]
BASIN_KEYS_DESKTOP = [*BASIN_KEYS_MOBILE, "serena"]

BASIN_SHORT_MOBILE = {
    "poniente": "Stgo Centro",
    "casa": "Nunoa Casa",
    "trabajo": "Las Condes",
    "pie_andino": "Pie Andino",
    "maipo": "S.J. Maipo",
    "cordillera": "Farellones",
    "renaca": "Renaca",
    "vina": "Vina d. Mar",
    "concon": "Concon",
    "quilpue": "Quilpue",
    "rancagua": "Rancagua",
}

BASIN_SHORT_DESKTOP = {
    "poniente": "Stgo Centro/Pon.",
    "casa": "Nunoa (Casa)",
    "trabajo": "Las Condes",
    "pie_andino": "Pie Andino (Reina)",
    "maipo": "San Jose de Maipo",
    "cordillera": "Farellones (2400m)",
    "renaca": "Renaca (Playa)",
    "vina": "Vina / Salinas",
    "concon": "Concon",
    "quilpue": "Quilpue (Interior)",
    "rancagua": "Rancagua",
    "serena": "La Serena/Coquim.",
}


def _iso_risk(iso_max: int) -> tuple[str, str]:
    if iso_max >= 2800:
        return "ALTO >2800m", PAL["red"]
    if iso_max >= 2400:
        return "MODERADO", PAL["yellow"]
    return "NORMAL", PAL["green"]


def _pick_peak_info(df: pl.DataFrame) -> dict | None:
    """Retorna la hora pico de precipitación (usando max entre IMERG P90 y ERA5 media)."""
    if len(df) == 0:
        return None
    scored = df.with_columns(
        pl.max_horizontal("imerg_1h_p90_mm", "tp_1h_mean_mm").alias("_peak_score")
    ).sort(["_peak_score", "lead_time_hours"], descending=[True, False])
    row = scored.row(0, named=True)
    dt_local = row["dt_end_local"]
    im_p50 = float(row["imerg_1h_p50_mm"]) if "imerg_1h_p50_mm" in row else 0.0
    im_p90 = float(row["imerg_1h_p90_mm"])
    tp_mean = float(row["tp_1h_mean_mm"])
    return {
        "dt_local": dt_local,
        "day_name": SPANISH_WEEKDAYS[dt_local.weekday()],
        "lead_h": int(row["lead_time_hours"]),
        "im_p50": im_p50,
        "im_p90": im_p90,
        "tp_mean": tp_mean,
        "intensity": max(im_p90, tp_mean),
    }


def _build_schedule_blocks(
    sub: pl.DataFrame,
    step_h: int,
    max_h: int,
    now_local_naive: datetime,
) -> tuple[pl.DataFrame, datetime | None]:
    """Agrupa el pronóstico en bloques de step_h horas, arrancando desde la hora actual si aplica."""
    sub_local = sub.with_columns(
        (pl.col("end_time").dt.replace_time_zone(None) + SANTIAGO_TZ_OFFSET).alias("dt_end_local")
    )
    min_dt = sub_local["dt_end_local"].min()
    max_dt = sub_local["dt_end_local"].max()

    in_range = (
        isinstance(min_dt, datetime)
        and isinstance(max_dt, datetime)
        and min_dt <= now_local_naive <= max_dt
    )
    if in_range:
        cutoff = now_local_naive - timedelta(hours=step_h)
        filtered = sub_local.filter(pl.col("dt_end_local") >= cutoff)
        if len(filtered) > 0:
            sub_local = filtered.head(max_h)
        else:
            sub_local = sub_local.filter(pl.col("lead_time_hours") <= max_h)
    else:
        sub_local = sub_local.filter(pl.col("lead_time_hours") <= max_h)

    sub_h = sub_local.with_columns(
        ((pl.col("lead_time_hours") - 1) // step_h).alias("block_id")
    )
    blocks = sub_h.group_by("block_id").agg([
        pl.col("end_time").last().alias("end_time"),
        pl.col("dt_end_local").last().alias("dt_end_local"),
        pl.col("lead_time_hours").last().alias("lead_h"),
        pl.col("tp_1h_mean_mm").sum().round(1).alias("tp_mean"),
        pl.col("imerg_1h_p50_mm").sum().round(1).alias("im_p50"),
        pl.col("imerg_1h_p90_mm").sum().round(1).alias("im_p90"),
        pl.col("imerg_1h_p90_mm").max().round(1).alias("im_peak1h"),
        pl.col("temp_5km_p50_c").mean().round(1).alias("t5_c"),
        pl.col("iso0_5km_m").mean().round(0).cast(pl.Int64).alias("iso0_m"),
        pl.col("gust_kmh").max().round(1).alias("gust"),
        pl.col("pressure_p50_hpa").min().round(1).alias("pres"),
    ]).sort("lead_h")

    active_dt: datetime | None = None
    if in_range and len(blocks) > 0:
        for r in blocks.iter_rows(named=True):
            if r["dt_end_local"] >= now_local_naive:
                active_dt = r["dt_end_local"]
                break

    return blocks, active_dt


def _build_daily_df(sub: pl.DataFrame) -> pl.DataFrame:
    return (
        sub.with_columns((pl.col("end_time") + SANTIAGO_TZ_OFFSET).dt.date().alias("fecha_local"))
        .group_by("fecha_local")
        .agg([
            pl.col("tp_1h_mean_mm").sum().round(1).alias("era5_mm"),
            pl.col("imerg_1h_p90_mm").sum().round(1).alias("im90_mm"),
            pl.col("temp_5km_p50_c").min().round(0).cast(pl.Int64).alias("t_min"),
            pl.col("temp_5km_p50_c").max().round(0).cast(pl.Int64).alias("t_max"),
            pl.col("gust_kmh").max().round(0).cast(pl.Int64).alias("gust_max"),
        ])
        .sort("fecha_local")
    )


def _render_storm_mobile(
    c: Console,
    sub: pl.DataFrame,
    raw_df: pl.DataFrame,
    preset: dict,
    clean_key: str,
    elev_m: int,
    init_str: str,
    max_lead: int,
    tp_cum_mean: float,
    tp_cum_p75: float,
    imerg_cum_mean: float,
    imerg_cum_p90: float,
    peak_global: dict,
    peak_next: dict | None,
    peak_passed: bool,
    rem_info: dict | None,
    iso_min: int,
    iso_max: int,
    max_gust: float,
    min_pres: float,
    t5_min: float,
    t5_max: float,
    now_local_naive: datetime,
    hours: int | None = None,
    hourly: bool = True,
) -> None:
    """Renderizado compacto (<50 cols) estilo Omarchy Cyber HUD."""
    date_title = format_date_title(now_local_naive.date())
    print_header(
        c,
        preset_name=preset["name"],
        region=preset["region"],
        date_title=date_title,
        init_str=init_str,
        is_mobile=True,
        subtitle=f"SINOPTICO ~{elev_m}M",
    )

    iso_tag, iso_col = _iso_risk(iso_max)
    syn = Text()
    syn.append(f"ERA5 ({max_lead}h) ", style=f"bold {PAL['cyan']}")
    syn.append(f"{tp_cum_mean:5.1f} mm ", style=f"bold {PAL['fg']}")
    syn.append(f"(P75 {tp_cum_p75:.1f})\n", style=PAL["dim_fg"])

    syn.append("IMERG Sat  ", style=f"bold {PAL['magenta']}")
    syn.append(f"{imerg_cum_mean:5.1f} mm ", style=f"bold {PAL['fg']}")
    syn.append(f"(P90 {imerg_cum_p90:.1f})\n", style=PAL["dim_fg"])

    if rem_info is not None:
        syn.append(f"RESTA {rem_info['hours']:>3d}h ", style=f"bold {PAL['green']}")
        syn.append(f"{rem_info['tp_mean']:5.1f} mm ", style=f"bold {PAL['fg']}")
        syn.append(f"(IM90 {rem_info['im_p90']:.1f})\n", style=PAL["dim_fg"])

    if peak_passed:
        syn.append("PROX PICO  ", style=f"bold {PAL['yellow']}")
        if peak_next is not None and peak_next["intensity"] >= 0.1:
            syn.append(
                f"{peak_next['day_name']} {peak_next['dt_local'].strftime('%d/%m %Hh')} ",
                style=PAL["fg"],
            )
            syn.append(f"{peak_next['intensity']:.1f}mm/h\n", style=f"bold {PAL['magenta']}")
        else:
            syn.append("Sin lluvia restante\n", style=PAL["green"])
        syn.append("PICO RUN   ", style=PAL["dim_fg"])
        syn.append(
            f"{peak_global['day_name']} {peak_global['dt_local'].strftime('%d/%m %Hh')} "
            f"{peak_global['intensity']:.1f}mm/h (paso)\n",
            style=PAL["dim_fg"],
        )
    else:
        syn.append("PICO 1H    ", style=f"bold {PAL['yellow']}")
        syn.append(
            f"{peak_global['day_name']} {peak_global['dt_local'].strftime('%d/%m %Hh')} ",
            style=PAL["fg"],
        )
        syn.append(f"{peak_global['intensity']:.1f}mm/h\n", style=f"bold {PAL['magenta']}")

    syn.append("TEMP 5KM   ", style=f"bold {PAL['blue']}")
    syn.append(f"{t5_min:.0f}°", style=f"bold {temp_color(t5_min)}")
    syn.append("..", style=PAL["dim_fg"])
    syn.append(f"{t5_max:.0f}°C  ", style=f"bold {temp_color(t5_max)}")
    syn.append(f"RAF {max_gust:.0f}k  {min_pres:.0f}hPa\n", style=PAL["dim_fg"])

    syn.append("ISO 0°C    ", style=f"bold {PAL['blue']}")
    syn.append(f"{iso_min}..{iso_max}m ", style=f"bold {PAL['fg']}")
    syn.append_text(badge(iso_tag, iso_col, invert=True))

    c.print(Panel(
        syn,
        title=panel_title("01", "SINTESIS MESOESCALA", PAL["cyan"]),
        title_align="left",
        border_style=PAL["muted"],
        box=box.SQUARE,
        padding=(0, 1),
    ))

    daily = _build_daily_df(sub)
    dt = Table(box=None, header_style=f"bold {PAL['blue']}", padding=(0, 1), pad_edge=False, expand=True)
    dt.add_column("Dia", style=f"bold {PAL['fg']}", no_wrap=True)
    dt.add_column("ERA/IM90", justify="right", style=PAL["cyan"], no_wrap=True)
    dt.add_column("T5k", justify="center", no_wrap=True)
    dt.add_column("Bar", justify="center", no_wrap=True)

    for d in daily.iter_rows(named=True):
        f = d["fecha_local"]
        dia_str = f"{SPANISH_WEEKDAYS[f.weekday()]} {f.day:02d}/{f.month:02d}"
        era_val = d["era5_mm"]
        im90_val = d["im90_mm"]
        dt.add_row(
            dia_str,
            f"{era_val:4.1f}/{im90_val:4.1f}",
            Text(f"{d['t_min']}..{d['t_max']}°", style=temp_color(float(d["t_max"]))),
            render_rain_bar(era_val, max_scale=25.0, width=5),
        )
    dt.add_section()
    dt.add_row(
        Text("TOTAL", style=f"bold {PAL['fg']}"),
        Text(f"{tp_cum_mean:4.1f}/{imerg_cum_p90:4.1f}", style=f"bold {PAL['cyan']}"),
        Text(f"{t5_min:.0f}..{t5_max:.0f}°", style=PAL["dim_fg"]),
        "",
    )
    c.print(Panel(
        dt,
        title=panel_title("02", "RESUMEN DIARIO", PAL["magenta"]),
        title_align="left",
        border_style=PAL["muted"],
        box=box.SQUARE,
        padding=(0, 1),
    ))

    bt = Table(box=None, header_style=f"bold {PAL['blue']}", padding=(0, 1), pad_edge=False, expand=True)
    bt.add_column("Zona", style=PAL["fg"], no_wrap=True)
    bt.add_column("ERA5", justify="right", style=PAL["cyan"], no_wrap=True)
    bt.add_column("IM90", justify="right", style=PAL["magenta"], no_wrap=True)
    bt.add_column("T5k", justify="right", no_wrap=True)

    for bk in BASIN_KEYS_MOBILE:
        bp = PRESETS[bk]
        c5 = bp["coord"]
        bsub = raw_df.filter(
            (pl.col("lat").round(2) == round(c5[0], 2))
            & (pl.col("lon").round(2) == round(c5[1], 2))
        )
        if len(bsub) == 0:
            continue
        b_tp = float(bsub["tp_1h_mean_mm"].sum())
        b_im_90 = float(bsub["imerg_1h_p90_mm"].sum())
        b_tmin = float(bsub["temp_5km_p50_c"].min())
        b_tmax = float(bsub["temp_5km_p50_c"].max())
        is_sel = bk == clean_key
        marker = "▶" if is_sel else " "
        z_style = f"bold {PAL['yellow']}" if is_sel else PAL["fg"]
        bt.add_row(
            Text(f"{marker}{BASIN_SHORT_MOBILE.get(bk, bp['name'][:11])}", style=z_style),
            f"{b_tp:4.1f}",
            f"{b_im_90:4.1f}",
            Text(f"{b_tmin:2.0f}..{b_tmax:2.0f}°", style=temp_color(b_tmax)),
        )
    c.print(Panel(
        bt,
        title=panel_title("03", "GRADIENTE CUENCA", PAL["cyan"]),
        title_align="left",
        border_style=PAL["muted"],
        box=box.SQUARE,
        padding=(0, 1),
    ))

    step_h = 1 if hourly else 3
    max_h = hours if hours is not None else (36 if hourly else 48)
    blocks, active_dt = _build_schedule_blocks(sub, step_h=step_h, max_h=max_h, now_local_naive=now_local_naive)

    st = Table(box=None, header_style=f"bold {PAL['blue']}", padding=(0, 1), pad_edge=False, expand=True)
    st.add_column("Hora", style=PAL["fg"], no_wrap=True)
    st.add_column("ERA/IM", justify="right", style=PAL["cyan"], no_wrap=True)
    st.add_column("T/Iso0", justify="center", no_wrap=True)
    st.add_column("Raf", justify="right", style=PAL["dim_fg"], no_wrap=True)
    st.add_column("Bar", justify="center", no_wrap=True)

    for r in blocks.iter_rows(named=True):
        ft_local = r["dt_end_local"]
        day_name = SPANISH_WEEKDAYS[ft_local.weekday()]
        is_now = active_dt is not None and ft_local == active_dt
        prefix = "▶" if is_now else " "
        local_str = f"{prefix}{day_name} {ft_local.day:02d} {ft_local.hour:02d}h"
        tp_m = r["tp_mean"]
        im_90 = r["im_p90"]
        bar = render_rain_bar(tp_m, max_scale=4.0 * step_h, width=3)
        rain_str = f"{tp_m:3.1f}/{im_90:3.1f}" if (tp_m >= 0.1 or im_90 >= 0.2) else "  -  "
        iso0 = int(r["iso0_m"])
        is_rainy = tp_m >= 0.25 or im_90 >= 1.0
        if is_rainy:
            _, iso_c = _iso_risk(iso0)
            t_iso = Text(f"{r['t5_c']:2.0f}°/{iso0:4d}m", style=f"bold {iso_c}")
        else:
            t_iso = Text(f"{r['t5_c']:2.0f}°/  -  ", style=PAL["dim_fg"])
        st.add_row(
            Text(local_str, style=f"bold {PAL['yellow']}" if is_now else PAL["fg"]),
            rain_str,
            t_iso,
            f"{r['gust']:2.0f}k",
            bar,
        )

    c.print(Panel(
        st,
        title=panel_title("04", f"CRONOGRAMA {max_h}H • {step_h}H", PAL["blue"]),
        title_align="left",
        border_style=PAL["muted"],
        box=box.SQUARE,
        padding=(0, 1),
    ))
    if len(sub) > max_h:
        c.print(f"[{PAL['dim_fg']}]Mostrando {max_h}h de {max_lead}h. Ver todo: --hours 168[/]")


def _render_storm_desktop(
    c: Console,
    sub: pl.DataFrame,
    raw_df: pl.DataFrame,
    preset: dict,
    clean_key: str,
    target_5km: tuple[float, float],
    lat_10k: float,
    lon_10k: float,
    elev_m: int,
    init_str: str,
    max_lead: int,
    tp_cum_mean: float,
    tp_cum_p75: float,
    imerg_cum_mean: float,
    imerg_cum_p90: float,
    peak_global: dict,
    peak_next: dict | None,
    peak_passed: bool,
    rem_info: dict | None,
    iso_min: int,
    iso_max: int,
    max_gust: float,
    min_pres: float,
    t5_min: float,
    t5_max: float,
    now_local_naive: datetime,
    hours: int | None = None,
    hourly: bool = True,
) -> None:
    """Renderizado extendido (>=108 cols) estilo Omarchy Cyber HUD."""
    date_title = format_date_title(now_local_naive.date())
    print_header(
        c,
        preset_name=preset["name"],
        region=f"{preset['region']} (~{elev_m}m)",
        date_title=date_title,
        init_str=init_str,
        is_mobile=False,
        subtitle="SINOPTICO 5KM/10KM",
    )

    iso_tag, iso_col = _iso_risk(iso_max)

    accum_txt = Text()
    accum_txt.append("ERA5 (10km):  ", style=f"bold {PAL['cyan']}")
    accum_txt.append(f"{tp_cum_mean:5.1f} mm ", style=f"bold {PAL['fg']}")
    if rem_info is not None:
        accum_txt.append(f"(P75 {tp_cum_p75:.1f} | Resta {rem_info['tp_mean']:.1f})\n", style=PAL["dim_fg"])
    else:
        accum_txt.append(f"(P75 {tp_cum_p75:.1f} mm)\n", style=PAL["dim_fg"])
    accum_txt.append("IMERG (10km): ", style=f"bold {PAL['magenta']}")
    accum_txt.append(f"{imerg_cum_mean:5.1f} mm ", style=f"bold {PAL['fg']}")
    if rem_info is not None:
        accum_txt.append(f"(P90 {imerg_cum_p90:.1f} | Resta {rem_info['im_p90']:.1f})\n", style=PAL["dim_fg"])
    else:
        accum_txt.append(f"(P90 {imerg_cum_p90:.1f} mm)\n", style=PAL["dim_fg"])
    accum_txt.append(
        f"5km ({target_5km[0]:.2f},{target_5km[1]:.2f}) | 10km ({lat_10k:.2f},{lon_10k:.2f})",
        style=PAL["dim_fg"],
    )

    card_accum = Panel(
        accum_txt,
        title=panel_title("01", f"ACUMULADO {max_lead}H", PAL["cyan"]),
        title_align="left",
        border_style=PAL["muted"],
        box=box.SQUARE,
        padding=(0, 1),
    )

    meso_txt = Text()
    if peak_passed:
        meso_txt.append("Prox 1h: ", style=f"bold {PAL['yellow']}")
        if peak_next is not None and peak_next["intensity"] >= 0.1:
            meso_txt.append(
                f"{peak_next['day_name']} {peak_next['dt_local'].strftime('%d/%m %H:%M')} (+{peak_next['lead_h']}h) ",
                style=PAL["fg"],
            )
            meso_txt.append(f"{peak_next['intensity']:.1f} mm/h\n", style=f"bold {PAL['magenta']}")
        else:
            meso_txt.append("Sin lluvia restante\n", style=PAL["green"])
        meso_txt.append("PicoRun: ", style=PAL["dim_fg"])
        meso_txt.append(
            f"{peak_global['day_name']} {peak_global['dt_local'].strftime('%d/%m %H:%M')} "
            f"(paso) {peak_global['intensity']:.1f} mm/h\n",
            style=PAL["dim_fg"],
        )
    else:
        meso_txt.append("Pico 1h: ", style=f"bold {PAL['magenta']}")
        meso_txt.append(
            f"{peak_global['day_name']} {peak_global['dt_local'].strftime('%d/%m %H:%M')} (+{peak_global['lead_h']}h) ",
            style=PAL["fg"],
        )
        meso_txt.append(
            f"{peak_global['im_p50']:.1f}/{peak_global['im_p90']:.1f} mm/h\n",
            style=f"bold {PAL['yellow']}",
        )
    meso_txt.append("T5k: ", style=f"bold {PAL['cyan']}")
    meso_txt.append(f"{t5_min:.0f}..{t5_max:.0f}°C ", style=f"bold {temp_color(t5_max)}")
    meso_txt.append("| Iso0: ", style=PAL["dim_fg"])
    meso_txt.append(f"{iso_min}..{iso_max}m ", style=f"bold {PAL['fg']}")
    meso_txt.append_text(badge(iso_tag, iso_col, invert=True))
    meso_txt.append("\n")
    meso_txt.append("Raf P90: ", style=f"bold {PAL['blue']}")
    meso_txt.append(f"{max_gust:.1f} km/h  ", style=f"bold {PAL['fg']}")
    meso_txt.append(f"| Pres Min: {min_pres:.1f} hPa", style=PAL["dim_fg"])

    card_meso = Panel(
        meso_txt,
        title=panel_title("02", "MESOESCALA & PICO 1H", PAL["magenta"]),
        title_align="left",
        border_style=PAL["muted"],
        box=box.SQUARE,
        padding=(0, 1),
    )

    grid = Table.grid(expand=True, padding=(0, 1))
    grid.add_column(ratio=1)
    grid.add_column(ratio=1)
    grid.add_row(card_accum, card_meso)
    c.print(grid)

    daily = _build_daily_df(sub)
    dt = Table(box=None, header_style=f"bold {PAL['blue']}", padding=(0, 1), pad_edge=False, expand=True)
    dt.add_column("Dia", style=f"bold {PAL['fg']}", no_wrap=True)
    dt.add_column("ERA5 (mm)", justify="right", style=PAL["cyan"], no_wrap=True)
    dt.add_column("IMERG P90", justify="right", style=PAL["magenta"], no_wrap=True)
    dt.add_column("Temp 5km", justify="center", no_wrap=True)
    dt.add_column("Raf Max", justify="right", style=PAL["dim_fg"], no_wrap=True)
    dt.add_column("Intensidad", justify="left", no_wrap=True)

    for d in daily.iter_rows(named=True):
        f = d["fecha_local"]
        dia_str = f"{SPANISH_WEEKDAYS[f.weekday()]} {f.day:02d}/{f.month:02d}"
        dt.add_row(
            dia_str,
            f"{d['era5_mm']:5.1f}",
            f"{d['im90_mm']:5.1f}",
            Text(f"{d['t_min']:2d}..{d['t_max']:2d}°C", style=temp_color(float(d["t_max"]))),
            f"{d['gust_max']:3d} km/h",
            render_rain_bar(d["era5_mm"], max_scale=25.0, width=10),
        )
    c.print(Panel(
        dt,
        title=panel_title("03", "RESUMEN DIARIO", PAL["yellow"]),
        title_align="left",
        border_style=PAL["muted"],
        box=box.SQUARE,
        padding=(0, 1),
    ))

    bt = Table(box=None, header_style=f"bold {PAL['blue']}", padding=(0, 1), pad_edge=False, expand=True)
    bt.add_column("Zona", style=PAL["fg"], no_wrap=True)
    bt.add_column("Celda 5km", style=PAL["dim_fg"], no_wrap=True)
    bt.add_column("ERA5 (mm)", justify="right", style=PAL["cyan"], no_wrap=True)
    bt.add_column("IM M/P90", justify="right", style=PAL["magenta"], no_wrap=True)
    bt.add_column("Pico 1h", justify="right", style=f"bold {PAL['yellow']}", no_wrap=True)
    bt.add_column("Temp 5km", justify="right", no_wrap=True)
    bt.add_column("Vto 100m", justify="right", style=PAL["dim_fg"], no_wrap=True)

    for bk in BASIN_KEYS_DESKTOP:
        bp = PRESETS[bk]
        c5 = bp["coord"]
        bsub = raw_df.filter(
            (pl.col("lat").round(2) == round(c5[0], 2))
            & (pl.col("lon").round(2) == round(c5[1], 2))
        )
        if len(bsub) == 0:
            continue
        b_tp = float(bsub["tp_1h_mean_mm"].sum())
        b_im_m = float(bsub["imerg_1h_mean_mm"].sum())
        b_im_90 = float(bsub["imerg_1h_p90_mm"].sum())
        b_pk1h = float(bsub["imerg_1h_p90_mm"].max())
        b_tmin = float(bsub["temp_5km_p50_c"].min())
        b_tmax = float(bsub["temp_5km_p50_c"].max())
        b_w100 = float(bsub["wind_100m_p90_kmh"].max())
        is_sel = bk == clean_key
        marker = "▶" if is_sel else " "
        z_style = f"bold {PAL['yellow']}" if is_sel else PAL["fg"]
        bt.add_row(
            Text(f"{marker} {BASIN_SHORT_DESKTOP.get(bk, bp['name'][:18])}", style=z_style),
            f"{c5[0]:.2f},{c5[1]:.2f}",
            f"{b_tp:5.1f}",
            f"{b_im_m:4.1f}/{b_im_90:4.1f}",
            f"{b_pk1h:4.1f}",
            Text(f"{b_tmin:2.0f}..{b_tmax:2.0f}°C", style=temp_color(b_tmax)),
            f"{b_w100:2.0f} km/h",
        )
    c.print(Panel(
        bt,
        title=panel_title("04", f"GRADIENTE TOPOGRAFICO CHILE CENTRAL ({max_lead}H)", PAL["cyan"]),
        title_align="left",
        border_style=PAL["muted"],
        box=box.SQUARE,
        padding=(0, 1),
    ))

    step_h = 1 if hourly else 3
    max_h = hours if hours is not None else (48 if hourly else max_lead)
    blocks, active_dt = _build_schedule_blocks(sub, step_h=step_h, max_h=max_h, now_local_naive=now_local_naive)

    st = Table(box=None, header_style=f"bold {PAL['blue']}", padding=(0, 1), pad_edge=False, expand=True)
    st.add_column("Hora CLT", style=PAL["fg"], no_wrap=True)
    st.add_column("H+", justify="right", style=PAL["dim_fg"], no_wrap=True)
    st.add_column("Bar", no_wrap=True)
    st.add_column(f"ERA/IM90 ({step_h}h)", justify="right", style=PAL["cyan"], no_wrap=True)
    st.add_column("Pico 1h", justify="right", style=PAL["magenta"], no_wrap=True)
    st.add_column("T5k / Iso0°", justify="right", no_wrap=True)
    st.add_column("Rafaga", justify="right", style=PAL["fg"], no_wrap=True)
    st.add_column("Presion", justify="right", style=PAL["dim_fg"], no_wrap=True)

    for r in blocks.iter_rows(named=True):
        ft_local = r["dt_end_local"]
        day_name = SPANISH_WEEKDAYS[ft_local.weekday()]
        is_now = active_dt is not None and ft_local == active_dt
        prefix = "▶" if is_now else " "
        local_str = f"{prefix} {day_name} {ft_local.day:02d} {ft_local.hour:02d}:00"
        h_str = f"+{r['lead_h']:03d}h"
        tp_m = r["tp_mean"]
        im_90 = r["im_p90"]
        pk1 = r["im_peak1h"]
        bar = render_rain_bar(tp_m, max_scale=4.0 * step_h, width=6)
        rain_str = f"{tp_m:4.1f}/{im_90:4.1f} mm" if (tp_m >= 0.1 or im_90 >= 0.2) else "     -     "
        pk_str = f"{pk1:4.1f} mm" if pk1 >= 0.2 else "  -   "
        is_rainy = tp_m >= 0.25 or im_90 >= 1.0
        iso0 = int(r["iso0_m"])
        if is_rainy:
            _, iso_c = _iso_risk(iso0)
            t_iso = Text(f"{r['t5_c']:4.1f}°/{iso0:4d}m", style=f"bold {iso_c}")
        else:
            t_iso = Text(f"{r['t5_c']:4.1f}°/  -  ", style=PAL["dim_fg"])
        st.add_row(
            Text(local_str, style=f"bold {PAL['yellow']}" if is_now else PAL["fg"]),
            h_str,
            bar,
            rain_str,
            pk_str,
            t_iso,
            f"{r['gust']:4.1f} km/h",
            f"{r['pres']:6.1f} hPa",
        )
    c.print(Panel(
        st,
        title=panel_title("05", f"CRONOGRAMA MESOESCALA • {max_h}H • PASOS {step_h}H (CLT)", PAL["blue"]),
        title_align="left",
        border_style=PAL["muted"],
        box=box.SQUARE,
        padding=(0, 1),
    ))
    if len(sub) > max_h:
        c.print(f"[{PAL['dim_fg']}]Mostrando {max_h}h de {max_lead}h. Ver todo: --hours 168 o --3h[/]")


def render_storm_view(
    raw_df: pl.DataFrame,
    init_str: str,
    preset_key: str = "casa",
    is_mobile: bool = False,
    hours: int | None = None,
    hourly: bool = True,
    out_console: Console | None = None,
) -> None:
    """Renderiza el tablero sinóptico WeatherNext 3.0 con el estándar Omarchy Cyber HUD."""
    c = out_console or console
    clean_key = resolve_preset_key(preset_key)
    sub, preset = filter_preset_df(raw_df, clean_key, out_console=c)

    target_5km = preset["coord"]
    elev_m = int(preset.get("base_elev_m", 600))
    lat_10k = float(sub["lat_10km"][0]) if "lat_10km" in sub.columns else target_5km[0]
    lon_10k = float(sub["lon_10km"][0]) if "lon_10km" in sub.columns else target_5km[1]

    tp_cum_mean = float(sub["tp_1h_mean_mm"].sum()) if "tp_1h_mean_mm" in sub.columns else float(sub["tp_1h_p50_mm"].sum())
    tp_cum_p75 = float(sub["tp_1h_p75_mm"].sum()) if "tp_1h_p75_mm" in sub.columns else float(sub["tp_1h_p90_mm"].sum() * 0.75)
    imerg_cum_mean = float(sub["imerg_1h_mean_mm"].sum()) if "imerg_1h_mean_mm" in sub.columns else float(sub["imerg_1h_p50_mm"].sum())
    imerg_cum_p90 = float(sub["imerg_1h_p90_mm"].sum())

    sub = sub.with_columns([
        (pl.col("end_time").dt.replace_time_zone(None) + SANTIAGO_TZ_OFFSET).alias("dt_end_local"),
        (pl.lit(float(elev_m)) + pl.col("temp_5km_p50_c") / 0.0065).clip(lower_bound=0.0).round(0).cast(pl.Int64).alias("iso0_5km_m"),
        pl.max_horizontal(
            pl.col("wind_100m_p90_kmh") * 1.05,
            pl.col("wind_10m_p90_kmh") * 1.35,
            pl.col("wind_10m_p50_kmh") * 1.30 + pl.col("imerg_1h_p90_mm") * 1.2,
        ).round(1).alias("gust_kmh"),
    ])

    max_lead = int(sub["lead_time_hours"].max())
    now_local_naive = get_current_clt_time().replace(tzinfo=None)
    min_dt = sub["dt_end_local"].min()
    max_dt = sub["dt_end_local"].max()
    in_range = (
        isinstance(min_dt, datetime)
        and isinstance(max_dt, datetime)
        and min_dt <= now_local_naive <= max_dt
    )

    peak_global = _pick_peak_info(sub)
    assert peak_global is not None
    peak_passed = in_range and peak_global["dt_local"] < now_local_naive

    future_sub = sub.filter(pl.col("dt_end_local") >= now_local_naive) if in_range else sub
    peak_next = _pick_peak_info(future_sub) if peak_passed else None

    rem_info = None
    if in_range and 0 < len(future_sub) < len(sub):
        rem_info = {
            "hours": len(future_sub),
            "tp_mean": float(future_sub["tp_1h_mean_mm"].sum()),
            "im_p90": float(future_sub["imerg_1h_p90_mm"].sum()),
        }

    rainy_sub = sub.filter((pl.col("tp_1h_mean_mm") >= 0.25) | (pl.col("imerg_1h_p90_mm") >= 1.0))
    iso_source = rainy_sub if len(rainy_sub) > 0 else sub
    iso_min = int(iso_source["iso0_5km_m"].min())
    iso_max = int(iso_source["iso0_5km_m"].max())

    max_gust = float(sub["gust_kmh"].max())
    min_pres = float(sub["pressure_p50_hpa"].min())
    t5_min = float(sub["temp_5km_p50_c"].min())
    t5_max = float(sub["temp_5km_p50_c"].max())

    if is_mobile:
        _render_storm_mobile(
            c=c,
            sub=sub,
            raw_df=raw_df,
            preset=preset,
            clean_key=clean_key,
            elev_m=elev_m,
            init_str=init_str,
            max_lead=max_lead,
            tp_cum_mean=tp_cum_mean,
            tp_cum_p75=tp_cum_p75,
            imerg_cum_mean=imerg_cum_mean,
            imerg_cum_p90=imerg_cum_p90,
            peak_global=peak_global,
            peak_next=peak_next,
            peak_passed=peak_passed,
            rem_info=rem_info,
            iso_min=iso_min,
            iso_max=iso_max,
            max_gust=max_gust,
            min_pres=min_pres,
            t5_min=t5_min,
            t5_max=t5_max,
            now_local_naive=now_local_naive,
            hours=hours,
            hourly=hourly,
        )
    else:
        _render_storm_desktop(
            c=c,
            sub=sub,
            raw_df=raw_df,
            preset=preset,
            clean_key=clean_key,
            target_5km=target_5km,
            lat_10k=lat_10k,
            lon_10k=lon_10k,
            elev_m=elev_m,
            init_str=init_str,
            max_lead=max_lead,
            tp_cum_mean=tp_cum_mean,
            tp_cum_p75=tp_cum_p75,
            imerg_cum_mean=imerg_cum_mean,
            imerg_cum_p90=imerg_cum_p90,
            peak_global=peak_global,
            peak_next=peak_next,
            peak_passed=peak_passed,
            rem_info=rem_info,
            iso_min=iso_min,
            iso_max=iso_max,
            max_gust=max_gust,
            min_pres=min_pres,
            t5_min=t5_min,
            t5_max=t5_max,
            now_local_naive=now_local_naive,
            hours=hours,
            hourly=hourly,
        )


def display_wn3_tui(
    location_key: str = "casa",
    is_mobile: bool = False,
    hours: int | None = None,
    hourly: bool = True,
    parquet_path: str | None = None,
) -> None:
    """Punto de entrada programático para el analizador sinóptico WN3."""
    raw_df, init_str = load_wn3_parquet(parquet_path=parquet_path, out_console=console)
    render_storm_view(
        raw_df=raw_df,
        init_str=init_str,
        preset_key=location_key,
        is_mobile=is_mobile,
        hours=hours,
        hourly=hourly,
        out_console=console,
    )


def main():
    parser = argparse.ArgumentParser(description="WeatherNext 3.0 Storm TUI — Analizador Sinóptico Chile Central")
    parser.add_argument("--mobile", "-m", action="store_true", help="Formato optimizado para celular (<50 columnas)")
    parser.add_argument("--desktop", action="store_true", help="Formato amplio para escritorio (>=108 columnas)")
    parser.add_argument("--file", "-f", help="Ruta a un archivo Parquet específico", default=None)
    parser.add_argument("--hours", type=int, default=None, help="Número de horas a mostrar en el cronograma (ej: 36, 48, 168)")
    parser.add_argument("--hourly", "-1", action="store_true", help="Mostrar cronograma hora a hora (default)")
    parser.add_argument("--3h", dest="step_3h", action="store_true", help="Agrupar cronograma en bloques de 3 horas")
    parser.add_argument("--fetch", action="store_true", help="Extraer corrida WN3 de 168h antes de mostrar")
    parser.add_argument("--force", action="store_true", help="Forzar re-descarga aunque ya exista en disco")
    parser.add_argument("--source", choices=["bq", "zarr"], default=None, help="Backend de extracción: bq o zarr")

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

    raw_df, init_str = load_wn3_parquet(parquet_path=args.file, out_console=console)
    loc = resolve_location_arg(args)

    render_storm_view(
        raw_df=raw_df,
        init_str=init_str,
        preset_key=loc,
        is_mobile=is_mobile,
        hours=args.hours,
        hourly=not args.step_3h,
        out_console=console,
    )


if __name__ == "__main__":
    main()
