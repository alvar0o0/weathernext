#!/usr/bin/env python3
"""
WEATHERNEXT 3.0 — CLI TUI & ANALIZADOR SINÓPTICO CHILE CENTRAL (Google DeepMind)
Visualizador offline en terminal para snapshots Parquet de WeatherNext 3.0 (5 km / 10 km, paso 1h, 250 miembros).
Incluye soporte para presets de ubicación en RM, V Región y alrededores, y detección automática de terminal móvil.
"""

import argparse
from datetime import datetime, timedelta
from pathlib import Path
import sys

import polars as pl
from rich import box
from rich.console import Console
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

console = Console()

SANTIAGO_TZ_OFFSET = timedelta(hours=-3)
SPANISH_WEEKDAYS = ["Lun", "Mar", "Mié", "Jue", "Vie", "Sáb", "Dom"]

# Presets oficiales de Chile Central mapeados a WeatherNext 3.0 (0.05° / 5 km & 0.1° / 10 km)
PRESETS = {
    "casa": {
        "alias": "casa",
        "name": "Ñuñoa (Casa)",
        "desc": "Santiago Oriente • Plaza Ñuñoa",
        "target_5km": (-33.45, -70.60),
        "base_elev_m": 600.0,
    },
    "nunoa": {
        "alias": "nunoa",
        "name": "Ñuñoa",
        "desc": "Santiago Oriente • Plaza Ñuñoa",
        "target_5km": (-33.45, -70.60),
        "base_elev_m": 600.0,
    },
    "trabajo": {
        "alias": "trabajo",
        "name": "Las Condes (Trabajo)",
        "desc": "Santiago Oriente • Eje Apoquindo / Manquehue",
        "target_5km": (-33.40, -70.55),
        "base_elev_m": 720.0,
    },
    "las_condes": {
        "alias": "las_condes",
        "name": "Las Condes",
        "desc": "Santiago Oriente • Eje Apoquindo / Manquehue",
        "target_5km": (-33.40, -70.55),
        "base_elev_m": 720.0,
    },
    "pie_andino": {
        "alias": "pie_andino",
        "name": "Pie Andino (La Reina / Peñalolén)",
        "desc": "Falla de Ramón • Quebrada de Macul / Mahuida",
        "target_5km": (-33.45, -70.50),
        "base_elev_m": 950.0,
    },
    "las_condes_alto": {
        "alias": "las_condes_alto",
        "name": "Las Condes Alto / Cantagallo",
        "desc": "Precordillera Norte • Cantagallo / San Carlos",
        "target_5km": (-33.35, -70.50),
        "base_elev_m": 1050.0,
    },
    "cordillera": {
        "alias": "cordillera",
        "name": "Precordillera / Farellones",
        "desc": "Cordillera Andina • Farellones / Valle Nevado",
        "target_5km": (-33.35, -70.30),
        "base_elev_m": 2400.0,
    },
    "maipo": {
        "alias": "maipo",
        "name": "San José de Maipo (Cajón del Maipo)",
        "desc": "Precordillera Sur • Cuenca Río Maipo",
        "target_5km": (-33.65, -70.35),
        "base_elev_m": 1050.0,
    },
    "poniente": {
        "alias": "poniente",
        "name": "Santiago Centro / Poniente",
        "desc": "Valle Central • Santiago / Pudahuel / Maipú",
        "target_5km": (-33.45, -70.65),
        "base_elev_m": 520.0,
    },
    "norte": {
        "alias": "norte",
        "name": "Santiago Norte (Chicureo)",
        "desc": "Chicureo • Colina • Lampa",
        "target_5km": (-33.25, -70.70),
        "base_elev_m": 580.0,
    },
    "vina": {
        "alias": "vina",
        "name": "Viña del Mar / Las Salinas",
        "desc": "Litoral Central • Costa urbana / Playa",
        "target_5km": (-33.00, -71.55),
        "base_elev_m": 20.0,
    },
    "renaca": {
        "alias": "renaca",
        "name": "Reñaca",
        "desc": "Litoral Central • Playa principal",
        "target_5km": (-32.95, -71.55),
        "base_elev_m": 25.0,
    },
    "concon": {
        "alias": "concon",
        "name": "Concón",
        "desc": "Litoral Central • Borde costero norte",
        "target_5km": (-32.90, -71.50),
        "base_elev_m": 30.0,
    },
    "quilpue": {
        "alias": "quilpue",
        "name": "Quilpué",
        "desc": "Interior V Región • Valle Marga Marga",
        "target_5km": (-33.05, -71.45),
        "base_elev_m": 120.0,
    },
    "rancagua": {
        "alias": "rancagua",
        "name": "Rancagua (O'Higgins)",
        "desc": "Valle Cachapoal • Región de O'Higgins",
        "target_5km": (-34.15, -70.75),
        "base_elev_m": 500.0,
    },
    "serena": {
        "alias": "serena",
        "name": "La Serena / Coquimbo",
        "desc": "Norte Chico • Bahía de Coquimbo",
        "target_5km": (-29.95, -71.25),
        "base_elev_m": 40.0,
    },
}


def render_rain_bar(mm: float, max_scale: float = 15.0, width: int = 8) -> Text:
    """Genera una barra visual en caracteres Unicode con gradiente de color según mm."""
    if mm <= 0.05:
        return Text("·" * width, style="dim")

    ratio = min(1.0, mm / max_scale)
    filled = int(round(ratio * width))
    filled = max(1, min(width, filled))
    empty = width - filled
    bar_chars = "█" * filled + "░" * empty

    if mm < 2.0:
        color = "green"
    elif mm < 5.0:
        color = "cyan"
    elif mm < 10.0:
        color = "bright_blue"
    elif mm < 16.0:
        color = "bold magenta"
    else:
        color = "bold red on #330000"

    return Text(bar_chars, style=color)


def _display_wn3_mobile(
    sub: pl.DataFrame,
    raw_df: pl.DataFrame,
    preset: dict,
    clean_key: str,
    elev_m: int,
    init_str: str,
    tp_cum_mean: float,
    tp_cum_p75: float,
    imerg_cum_mean: float,
    imerg_cum_p90: float,
    peak_row: dict,
    peak_dt_local: datetime,
    peak_day_name: str,
    iso_min: int,
    iso_max: int,
    max_gust: float,
    min_pres: float,
    t5_min: float,
    t5_max: float,
    hours: int | None = None,
    hourly: bool = False,
):
    """Renderizado compacto de WeatherNext 3.0 optimizado para celulares (<60 columnas)."""
    header_text = Text()
    header_text.append("WEATHERNEXT 3.0 [Mobile 1h]\n", style="bold cyan")
    header_text.append(f"{preset['name']} • ~{elev_m}m\n", style="bold yellow")
    header_text.append(f"Corrida: {init_str} • 250 miembros", style="dim")
    console.print(Panel(header_text, border_style="cyan", box=box.ROUNDED))

    iso_risk_tag = "ALTO (>2800m)" if iso_max >= 2800 else ("MODERADO" if iso_max >= 2400 else "NORMAL")
    iso_risk_style = "bold red" if iso_max >= 2800 else ("bold yellow" if iso_max >= 2400 else "bold green")

    summary_text = Text()
    summary_text.append(f"Acumulado ({sub['lead_time_hours'].max()}h • 250m):\n", style="bold cyan")
    summary_text.append(f"  • ERA5-Head (10km):  {tp_cum_mean:>5.1f} mm ", style="bold white")
    summary_text.append(f"(P75: {tp_cum_p75:.1f})\n", style="dim")
    summary_text.append(f"  • IMERG Satélite:    {imerg_cum_mean:>5.1f} mm ", style="bold magenta")
    summary_text.append(f"(P90: {imerg_cum_p90:.1f})\n\n", style="dim")

    summary_text.append("Pico Horario (1h):\n", style="bold yellow")
    summary_text.append(f"  • {peak_day_name} {peak_dt_local.strftime('%d/%m %H:%M CLT')} (+{peak_row['lead_time_hours']}h)\n", style="bold white")
    summary_text.append(f"  • Intensidad: {peak_row['imerg_1h_p90_mm']:.1f} mm/h (ERA: {peak_row['tp_1h_mean_mm']:.1f})\n\n", style="bold white")

    summary_text.append("Mesoescala & Termodinámica:\n", style="bold bright_blue")
    summary_text.append(f"  • Temp 5km: {t5_min:.1f}°C a {t5_max:.1f}°C\n", style="bold white")
    summary_text.append(f"  • Iso 0°C:  {iso_min}–{iso_max} m (", style="bold white")
    summary_text.append(f"{iso_risk_tag}", style=iso_risk_style)
    summary_text.append(")\n", style="bold white")
    summary_text.append(f"  • Ráfagas:  {max_gust:.1f} km/h | Pres: {min_pres:.1f} hPa", style="bold white")

    console.print(Panel(summary_text, title="[bold]SÍNTESIS MESOESCALA WN3[/bold]", border_style="cyan", box=box.ROUNDED))

    daily = sub.with_columns(
        (pl.col("end_time") + SANTIAGO_TZ_OFFSET).dt.date().alias("fecha_local")
    ).group_by("fecha_local").agg([
        pl.col("tp_1h_mean_mm").sum().round(1).alias("era5_mm"),
        pl.col("imerg_1h_p90_mm").sum().round(1).alias("im90_mm"),
        pl.col("temp_5km_p50_c").min().round(0).cast(pl.Int64).alias("t_min"),
        pl.col("temp_5km_p50_c").max().round(0).cast(pl.Int64).alias("t_max"),
    ]).sort("fecha_local")

    daily_table = Table(
        title="Resumen por Día",
        box=box.ROUNDED,
        header_style="bold magenta",
        padding=(0, 1),
        expand=True,
    )
    daily_table.add_column("Día", style="bold white", width=11, no_wrap=True)
    daily_table.add_column("ERA5 / IM90", justify="right", style="bold cyan", width=13, no_wrap=True)
    daily_table.add_column("T°5k", justify="center", width=8, no_wrap=True)
    daily_table.add_column("Gráf", justify="center", width=6, no_wrap=True)

    for d in daily.iter_rows(named=True):
        f = d["fecha_local"]
        dia_str = f"{SPANISH_WEEKDAYS[f.weekday()]} {f.day:02d}/{f.month:02d}"
        era_val = d["era5_mm"]
        im90_val = d["im90_mm"]
        p_str = f"{era_val:4.1f}/{im90_val:4.1f}"
        t_str = f"{d['t_min']}..{d['t_max']}°"
        bar = render_rain_bar(era_val, max_scale=25.0, width=5)
        daily_table.add_row(dia_str, p_str, t_str, bar)

    daily_table.add_section()
    daily_table.add_row(
        "[bold white]TOTAL[/bold white]",
        f"[bold cyan]{tp_cum_mean:4.1f}[/bold cyan]/[bold magenta]{imerg_cum_p90:4.1f}[/bold magenta]",
        f"{t5_min:.0f}..{t5_max:.0f}°",
        "",
    )
    console.print(daily_table)

    basin_keys = ["poniente", "casa", "trabajo", "pie_andino", "maipo", "cordillera", "renaca", "vina", "concon", "quilpue", "rancagua"]
    short_names = {
        "poniente": "Stgo Centro",
        "casa": "Ñuñoa (Casa)",
        "trabajo": "Las Condes",
        "pie_andino": "Pie Andino",
        "maipo": "S.J. Maipo",
        "cordillera": "Farellones",
        "renaca": "Reñaca",
        "vina": "Viña d. Mar",
        "concon": "Concón",
        "quilpue": "Quilpué",
        "rancagua": "Rancagua",
    }

    basin_table = Table(
        title="Gradiente Cuenca & Costa WN3",
        box=box.ROUNDED,
        header_style="bold cyan",
        padding=(0, 1),
        expand=True,
    )
    basin_table.add_column("Zona", style="bold white", width=14, no_wrap=True)
    basin_table.add_column("ERA5", justify="right", style="bold cyan", width=7, no_wrap=True)
    basin_table.add_column("IM90", justify="right", style="bold magenta", width=7, no_wrap=True)
    basin_table.add_column("T°5k", justify="center", width=8, no_wrap=True)

    for bk in basin_keys:
        bp = PRESETS[bk]
        c5 = bp["target_5km"]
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
        marker = ">" if bk == clean_key else " "
        name_fmt = f"{marker}{short_names.get(bk, bp['name'][:12])}"
        basin_table.add_row(
            name_fmt,
            f"{b_tp:5.1f}",
            f"{b_im_90:5.1f}",
            f"{b_tmin:2.0f}..{b_tmax:2.0f}°",
        )
    console.print(basin_table)

    step_h = 1 if (hourly or (hours is not None and hours <= 36)) else 3
    max_h = hours if hours is not None else (36 if hourly else 48)
    sub_h = sub.filter(pl.col("lead_time_hours") <= max_h).with_columns(
        ((pl.col("lead_time_hours") - 1) // step_h).alias("block_id")
    )
    blocks = sub_h.group_by("block_id").agg([
        pl.col("end_time").last().alias("end_time"),
        pl.col("lead_time_hours").last().alias("lead_h"),
        pl.col("tp_1h_mean_mm").sum().round(1).alias("tp_mean"),
        pl.col("imerg_1h_p90_mm").sum().round(1).alias("im_p90"),
        pl.col("temp_5km_p50_c").mean().round(0).cast(pl.Int64).alias("t5_c"),
        pl.col("iso0_5km_m").mean().round(0).cast(pl.Int64).alias("iso0_m"),
        pl.col("gust_kmh").max().round(0).cast(pl.Int64).alias("gust"),
    ]).sort("lead_h")

    sched_table = Table(
        title=f"Cronograma {max_h}h (Pasos {step_h}h)",
        box=box.ROUNDED,
        header_style="bold cyan",
        padding=(0, 1),
        pad_edge=False,
    )
    sched_table.add_column("Hora", style="bold white", no_wrap=True)
    sched_table.add_column("ERA/IM", justify="right", style="bold cyan", no_wrap=True)
    sched_table.add_column("T°/Iso0", justify="center", no_wrap=True)
    sched_table.add_column("Ráf", justify="right", no_wrap=True)
    sched_table.add_column("Bar", justify="center", no_wrap=True)

    for r in blocks.iter_rows(named=True):
        ft_local = r["end_time"] + SANTIAGO_TZ_OFFSET
        day_name = SPANISH_WEEKDAYS[ft_local.weekday()]
        local_str = f"{day_name} {ft_local.day:02d} {ft_local.hour:02d}h"
        tp_m = r["tp_mean"]
        im_90 = r["im_p90"]
        bar = render_rain_bar(tp_m, max_scale=4.0 * step_h, width=3)
        rain_str = f"{tp_m:3.1f}/{im_90:3.1f}" if (tp_m >= 0.1 or im_90 >= 0.2) else "  -  "
        iso0 = int(r["iso0_m"])
        is_rainy = tp_m >= 0.25 or im_90 >= 1.0
        if is_rainy:
            iso_style = "bold red" if iso0 >= 2800 else ("yellow" if iso0 >= 2400 else "cyan")
            t_iso = Text(f"{r['t5_c']:2.0f}°/{iso0:4d}m", style=iso_style)
        else:
            t_iso = Text(f"{r['t5_c']:2.0f}°/  -  ", style="dim")
        sched_table.add_row(local_str, rain_str, t_iso, f"{r['gust']:2.0f}k", bar)
    console.print(sched_table)
    if len(sub) > max_h:
        console.print(f"[dim]Mostrando {max_h}h de {int(sub['lead_time_hours'].max())}h. Ver más: '--hours 168'[/dim]\n")


def _display_wn3_desktop(
    sub: pl.DataFrame,
    raw_df: pl.DataFrame,
    preset: dict,
    clean_key: str,
    target_5km: tuple[float, float],
    lat_10k: float,
    lon_10k: float,
    elev_m: int,
    init_str: str,
    tp_cum_mean: float,
    tp_cum_p75: float,
    imerg_cum_mean: float,
    imerg_cum_p90: float,
    peak_row: dict,
    peak_dt_local: datetime,
    peak_day_name: str,
    iso_min: int,
    iso_max: int,
    max_gust: float,
    min_pres: float,
    t5_min: float,
    t5_max: float,
    hours: int | None = None,
    hourly: bool = False,
):
    """Renderizado completo de WeatherNext 3.0 para terminales de escritorio (>=80 columnas)."""
    header_text = Text()
    header_text.append("WEATHERNEXT 3.0 (HIGH-RES 5km / 10km • PASO 1h • 250 MIEMBROS)\n", style="bold cyan")
    header_text.append(f"Ubicación: {preset['name']} ({preset['desc']} • Cota ~{elev_m}m)\n", style="bold yellow")
    header_text.append(
        f"Celda 5km (T°): ({target_5km[0]:.2f}°, {target_5km[1]:.2f}°) | Celda 10km: ({lat_10k:.2f}°, {lon_10k:.2f}°) | Corrida: {init_str}",
        style="dim",
    )
    console.print(Panel(header_text, border_style="cyan", box=box.ROUNDED))

    max_lead = int(sub["lead_time_hours"].max())
    card_accum = Panel(
        f"[bold cyan]ERA5-Head (10km Media 250m):[/bold cyan] [bold white]{tp_cum_mean:.1f} mm[/bold white] [dim](P75: {tp_cum_p75:.1f} mm)[/dim]\n"
        f"[bold magenta]IMERG-Satélite (10km Media):[/bold magenta] [bold white]{imerg_cum_mean:.1f} mm[/bold white] [dim](Suma P90: {imerg_cum_p90:.1f} mm)[/dim]\n"
        f"[dim]Horizonte: {max_lead} horas (paso de 1h continuo)[/dim]",
        title=f"Acumulado {max_lead}h (250 Trayectorias WN3)",
        border_style="cyan",
        box=box.ROUNDED,
    )

    iso_risk_tag = "ALTO (>2800m)" if iso_max >= 2800 else ("MODERADO" if iso_max >= 2400 else "NORMAL (Nieve Andina)")
    iso_risk_style = "bold red" if iso_max >= 2800 else ("bold yellow" if iso_max >= 2400 else "bold green")
    card_meso = Panel(
        f"[bold magenta]Hora Pico (1h):[/bold magenta] {peak_day_name} {peak_dt_local.strftime('%d/%m %H:%M CLT')} (+{peak_row['lead_time_hours']}h) • "
        f"[bold]P50: {peak_row['imerg_1h_p50_mm']:.1f} mm/h | P90: {peak_row['imerg_1h_p90_mm']:.1f} mm/h[/bold]\n"
        f"[bold cyan]Temp 5km (Station-Head):[/bold cyan] {t5_min:.1f}°C a {t5_max:.1f}°C | "
        f"[bold]Iso 0°C:[/bold] {iso_min}–{iso_max} m ([{iso_risk_style}]{iso_risk_tag}[/{iso_risk_style}])\n"
        f"[bold]Ráfagas P90 (100m):[/bold] {max_gust:.1f} km/h | [bold]Presión Mín:[/bold] {min_pres:.1f} hPa",
        title="Mesoescala 5 km & Intensidad Horaria (1h)",
        border_style="cyan",
        box=box.ROUNDED,
    )

    grid = Table.grid(expand=True, padding=(0, 1))
    grid.add_column(ratio=1)
    grid.add_column(ratio=1)
    grid.add_row(card_accum, card_meso)
    console.print(grid)

    basin_keys = [
        "poniente", "casa", "trabajo", "pie_andino", "maipo", "cordillera",
        "renaca", "vina", "concon", "quilpue", "rancagua", "serena",
    ]
    short_names = {
        "poniente": "Stgo Centro/Pon.",
        "casa": "Ñuñoa (Casa)",
        "trabajo": "Las Condes",
        "pie_andino": "Pie Andino(Reina)",
        "maipo": "San José de Maipo",
        "cordillera": "Farellones(2400m)",
        "renaca": "Reñaca (Playa)",
        "vina": "Viña / Salinas",
        "concon": "Concón",
        "quilpue": "Quilpué (Interior)",
        "rancagua": "Rancagua",
        "serena": "La Serena/Coquim.",
    }

    basin_table = Table(
        title=f"Gradiente Topográfico Chile Central WN3 (Celdas 5 km & 10 km • {max_lead}h)",
        box=box.SIMPLE_HEAVY,
        header_style="bold cyan",
        padding=(0, 1),
        pad_edge=False,
    )
    basin_table.add_column("Zona", style="bold white", no_wrap=True)
    basin_table.add_column("5km", style="dim", no_wrap=True)
    basin_table.add_column("TP(mm)", justify="right", style="bold cyan", no_wrap=True)
    basin_table.add_column("IM_M/P90", justify="right", style="magenta", no_wrap=True)
    basin_table.add_column("Pk1h", justify="right", style="bold yellow", no_wrap=True)
    basin_table.add_column("T°5km", justify="right", no_wrap=True)
    basin_table.add_column("Vto", justify="right", no_wrap=True)

    for bk in basin_keys:
        bp = PRESETS[bk]
        c5 = bp["target_5km"]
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
        marker = ">" if bk == clean_key else " "
        basin_table.add_row(
            f"{marker}{short_names.get(bk, bp['name'][:17])}",
            f"{c5[0]:.2f},{c5[1]:.2f}",
            f"{b_tp:5.1f}",
            f"{b_im_m:4.1f}/{b_im_90:3.0f}",
            f"{b_pk1h:4.1f}",
            f"{b_tmin:2.0f}..{b_tmax:2.0f}°",
            f"{b_w100:2.0f}k",
        )
    console.print(basin_table)

    step_h = 1 if (hourly or (hours is not None and hours <= 48)) else 3
    max_h = hours if hours is not None else max_lead
    sub_h = sub.filter(pl.col("lead_time_hours") <= max_h).with_columns(
        ((pl.col("lead_time_hours") - 1) // step_h).alias("block_id")
    )
    blocks = sub_h.group_by("block_id").agg([
        pl.col("end_time").last().alias("end_time"),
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

    sched_table = Table(
        title=f"Cronograma Mesoescala WeatherNext 3.0 en {preset['name']} (Pasos de {step_h}h • Hora CLT)",
        box=box.SIMPLE_HEAVY,
        header_style="bold cyan",
        padding=(0, 1),
        pad_edge=False,
    )
    sched_table.add_column("Hora CLT", style="bold white", no_wrap=True)
    sched_table.add_column("H+", justify="right", style="cyan", no_wrap=True)
    sched_table.add_column("Bar", no_wrap=True)
    sched_table.add_column(f"TP/IM90({step_h}h)", justify="right", style="bold cyan", no_wrap=True)
    sched_table.add_column("Pico1h", justify="right", style="bold magenta", no_wrap=True)
    sched_table.add_column("T°5k/Iso0°", justify="right", no_wrap=True)
    sched_table.add_column("Ráf", justify="right", no_wrap=True)
    sched_table.add_column("Pres", justify="right", no_wrap=True)

    for r in blocks.iter_rows(named=True):
        ft_local = r["end_time"] + SANTIAGO_TZ_OFFSET
        day_name = SPANISH_WEEKDAYS[ft_local.weekday()]
        local_str = f"{day_name} {ft_local.day:02d} {ft_local.hour:02d}h"
        h_str = f"+{r['lead_h']:02d}h"
        tp_m = r["tp_mean"]
        im_90 = r["im_p90"]
        pk1 = r["im_peak1h"]
        bar = render_rain_bar(tp_m, max_scale=4.0 * step_h, width=4)
        rain_str = f"{tp_m:4.1f}/{im_90:4.1f}mm" if (tp_m >= 0.1 or im_90 >= 0.2) else "     -     "
        pk_str = f"{pk1:4.1f}mm" if pk1 >= 0.2 else "  -   "
        is_rainy = tp_m >= 0.25 or im_90 >= 1.0
        iso0 = int(r["iso0_m"])
        if is_rainy:
            iso_style = "bold red" if iso0 >= 2800 else ("yellow" if iso0 >= 2400 else "cyan")
            t_iso = Text(f"{r['t5_c']:3.0f}°/{iso0:4d}m", style=iso_style)
        else:
            t_iso = Text(f"{r['t5_c']:3.0f}°/  -  ", style="dim")
        sched_table.add_row(
            local_str,
            h_str,
            bar,
            rain_str,
            pk_str,
            t_iso,
            f"{r['gust']:4.1f}k",
            f"{r['pres']:6.1f}",
        )
    console.print(sched_table)


def display_wn3_tui(
    location_key: str = "casa",
    is_mobile: bool = False,
    hours: int | None = None,
    hourly: bool = False,
    parquet_path: str | None = None,
):
    """Renderiza el dashboard de alta resolución WeatherNext 3.0 (0.05°/5km & 0.1°/10km, paso 1h, 250 miembros)."""
    clean_key = location_key.lower().replace("-", "_")
    wn3_path = Path(parquet_path) if parquet_path else Path("data/weathernext3_latest.parquet")
    if not wn3_path.exists():
        console.print(f"[bold red]Error:[/bold red] No existe {wn3_path}. Ejecuta './storm --fetch' o './weather --fetch'.")
        sys.exit(1)

    raw_df = pl.read_parquet(wn3_path)
    preset = PRESETS.get(clean_key, PRESETS["casa"])
    target_5km = preset["target_5km"]
    elev_m = int(preset.get("base_elev_m", 600))

    sub = raw_df.filter(
        (pl.col("lat").round(2) == round(target_5km[0], 2))
        & (pl.col("lon").round(2) == round(target_5km[1], 2))
    ).sort("lead_time_hours")

    if len(sub) == 0:
        console.print(f"[bold red]Error:[/bold red] Coordenada 5 km {target_5km} no encontrada en {wn3_path.name}.")
        sys.exit(1)

    init_dt = sub["init_time"][0]
    init_str = init_dt.strftime("%Y-%m-%d %H:%M UTC") if isinstance(init_dt, datetime) else str(init_dt)[:16]
    lat_10k = float(sub["lat_10km"][0])
    lon_10k = float(sub["lon_10km"][0])

    tp_cum_mean = float(sub["tp_1h_mean_mm"].sum()) if "tp_1h_mean_mm" in sub.columns else float(sub["tp_1h_p50_mm"].sum())
    tp_cum_p75 = float(sub["tp_1h_p75_mm"].sum()) if "tp_1h_p75_mm" in sub.columns else float(sub["tp_1h_p90_mm"].sum() * 0.75)
    imerg_cum_mean = float(sub["imerg_1h_mean_mm"].sum()) if "imerg_1h_mean_mm" in sub.columns else float(sub["imerg_1h_p50_mm"].sum())
    imerg_cum_p90 = float(sub["imerg_1h_p90_mm"].sum())

    sub = sub.with_columns([
        (pl.lit(float(elev_m)) + pl.col("temp_5km_p50_c") / 0.0065).clip(lower_bound=0.0).round(0).cast(pl.Int64).alias("iso0_5km_m"),
        pl.max_horizontal(
            pl.col("wind_100m_p90_kmh") * 1.05,
            pl.col("wind_10m_p90_kmh") * 1.35,
            pl.col("wind_10m_p50_kmh") * 1.30 + pl.col("imerg_1h_p90_mm") * 1.2,
        ).round(1).alias("gust_kmh"),
    ])

    peak_row = sub.sort("imerg_1h_p90_mm", descending=True).row(0, named=True)
    peak_dt_local = peak_row["end_time"] + SANTIAGO_TZ_OFFSET
    peak_day_name = SPANISH_WEEKDAYS[peak_dt_local.weekday()]

    rainy_sub = sub.filter((pl.col("tp_1h_mean_mm") >= 0.25) | (pl.col("imerg_1h_p90_mm") >= 1.0))
    if len(rainy_sub) > 0:
        iso_min = int(rainy_sub["iso0_5km_m"].min())
        iso_max = int(rainy_sub["iso0_5km_m"].max())
    else:
        iso_min = int(sub["iso0_5km_m"].min())
        iso_max = int(sub["iso0_5km_m"].max())

    max_gust = float(sub["gust_kmh"].max())
    min_pres = float(sub["pressure_p50_hpa"].min())
    t5_min = float(sub["temp_5km_p50_c"].min())
    t5_max = float(sub["temp_5km_p50_c"].max())

    if is_mobile:
        _display_wn3_mobile(
            sub=sub,
            raw_df=raw_df,
            preset=preset,
            clean_key=clean_key,
            elev_m=elev_m,
            init_str=init_str,
            tp_cum_mean=tp_cum_mean,
            tp_cum_p75=tp_cum_p75,
            imerg_cum_mean=imerg_cum_mean,
            imerg_cum_p90=imerg_cum_p90,
            peak_row=peak_row,
            peak_dt_local=peak_dt_local,
            peak_day_name=peak_day_name,
            iso_min=iso_min,
            iso_max=iso_max,
            max_gust=max_gust,
            min_pres=min_pres,
            t5_min=t5_min,
            t5_max=t5_max,
            hours=hours,
            hourly=hourly,
        )
    else:
        _display_wn3_desktop(
            sub=sub,
            raw_df=raw_df,
            preset=preset,
            clean_key=clean_key,
            target_5km=target_5km,
            lat_10k=lat_10k,
            lon_10k=lon_10k,
            elev_m=elev_m,
            init_str=init_str,
            tp_cum_mean=tp_cum_mean,
            tp_cum_p75=tp_cum_p75,
            imerg_cum_mean=imerg_cum_mean,
            imerg_cum_p90=imerg_cum_p90,
            peak_row=peak_row,
            peak_dt_local=peak_dt_local,
            peak_day_name=peak_day_name,
            iso_min=iso_min,
            iso_max=iso_max,
            max_gust=max_gust,
            min_pres=min_pres,
            t5_min=t5_min,
            t5_max=t5_max,
            hours=hours,
            hourly=hourly,
        )


def main():
    parser = argparse.ArgumentParser(description="WeatherNext 3.0 Storm TUI — Analizador Chile Central")
    parser.add_argument("--file", "-f", help="Ruta a un archivo Parquet específico", default=None)
    parser.add_argument("--hours", type=int, default=None, help="Número de horas a mostrar en el cronograma (ej: 36, 48, 168)")
    parser.add_argument("--hourly", "-1", action="store_true", help="Mostrar cronograma hora a hora (paso de 1h)")
    parser.add_argument("--mobile", "-m", action="store_true", help="Formato optimizado para celular / pantallas estrechas (<65 columnas)")
    parser.add_argument("--fetch", action="store_true", help="Extraer primero la última corrida de WeatherNext 3.0")
    parser.add_argument("--fetch-wn3", action="store_true", help="Alias retrocompatible de --fetch")
    parser.add_argument("--wn3", "-3", action="store_true", help="Alias no-op retrocompatible (WN3 es el motor único)")
    parser.add_argument("--wn3-mobile", "-3m", action="store_true", help="Alias retrocompatible de --mobile")
    parser.add_argument("--source", choices=["bq", "zarr"], default=None, help="Motor de extracción: bq (BigQuery) o zarr (GCS Zarr v3)")
    parser.add_argument("--force", action="store_true", help="Forzar re-descarga de la corrida aunque ya exista en disco")
    parser.add_argument("--app", action="store_true", help="Abrir la App del Clima Modo Verano (weather_app.py)")
    parser.add_argument("--desktop", action="store_true", help="Forzar vista de escritorio extendida en --app")

    # Modos de ubicación Chile Central
    parser.add_argument("--casa", action="store_true", help="Pronóstico para Ñuñoa (Casa)")
    parser.add_argument("--trabajo", action="store_true", help="Pronóstico para Las Condes (Trabajo)")
    parser.add_argument("--poniente", action="store_true", help="Pronóstico para Santiago Centro / Poniente")
    parser.add_argument("--cordillera", action="store_true", help="Pronóstico para Precordillera / Farellones")
    parser.add_argument("--pie-andino", action="store_true", help="Pronóstico para Pie Andino (La Reina / Peñalolén)")
    parser.add_argument("--maipo", action="store_true", help="Pronóstico para San José de Maipo")
    parser.add_argument("--norte", action="store_true", help="Pronóstico para Santiago Norte (Chicureo)")
    parser.add_argument("--vina", action="store_true", help="Pronóstico para Viña del Mar / Las Salinas")
    parser.add_argument("--renaca", action="store_true", help="Pronóstico para Reñaca")
    parser.add_argument("--concon", action="store_true", help="Pronóstico para Concón")
    parser.add_argument("--quilpue", action="store_true", help="Pronóstico para Quilpué")
    parser.add_argument("--lugar", "-l", help="Alias de ubicación (casa, trabajo, poniente, pie_andino, maipo, cordillera, vina, renaca, concon, quilpue, rancagua, serena)", default=None)

    normalized_argv = []
    for arg in sys.argv[1:]:
        if arg in ("fetch", "fetch-wn3", "casa", "trabajo", "vina", "renaca", "concon", "quilpue", "app"):
            normalized_argv.append(f"--{arg}")
        else:
            normalized_argv.append(arg)

    args = parser.parse_args(normalized_argv)

    if args.wn3_mobile:
        args.mobile = True

    global console
    is_mobile = args.mobile or console.width < 68
    if is_mobile:
        target_width = 50 if (args.mobile and console.width >= 68) else console.width
        console = Console(width=target_width, height=console.size.height or 40)
    elif console.width < 96:
        console = Console(width=96, height=console.size.height or 40)

    if args.trabajo:
        loc = "trabajo"
    elif args.poniente:
        loc = "poniente"
    elif args.cordillera:
        loc = "cordillera"
    elif args.pie_andino:
        loc = "pie_andino"
    elif args.maipo:
        loc = "maipo"
    elif args.norte:
        loc = "norte"
    elif args.vina:
        loc = "vina"
    elif args.renaca:
        loc = "renaca"
    elif args.concon:
        loc = "concon"
    elif args.quilpue:
        loc = "quilpue"
    elif args.lugar:
        loc = args.lugar
    else:
        loc = "casa"

    if args.fetch or args.fetch_wn3:
        from query_weathernext3 import extract_weathernext3_entry
        extract_weathernext3_entry(hours=args.hours, source=args.source, force=args.force)

    if args.app:
        from weather_app import display_weather_app
        app_mobile = not args.desktop
        display_weather_app(location_key=loc, is_mobile=app_mobile)
        return

    display_wn3_tui(
        location_key=loc,
        is_mobile=is_mobile,
        hours=args.hours,
        hourly=args.hourly,
        parquet_path=args.file,
    )


if __name__ == "__main__":
    main()
