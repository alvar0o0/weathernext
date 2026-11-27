#!/usr/bin/env python3
"""
WEATHER APP TUI — Modo Verano Chile Central (WeatherNext 3.0).
Interfaz CLI/TUI sobria y mobile-first (<50 columnas por defecto en terminales estrechas),
impulsada por el motor físico summer_metrics.py sobre snapshots WN3 (5 km / 10 km, 1h).
"""

import argparse
from datetime import date, datetime, timedelta
from pathlib import Path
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
    detect_coastal_trough,
    ensure_local_columns,
    wind_dir_to_cardinal,
)

console = Console()

SPANISH_WEEKDAYS = ["Lun", "Mar", "Mie", "Jue", "Vie", "Sab", "Dom"]
SPANISH_MONTHS = ["", "Ene", "Feb", "Mar", "Abr", "May", "Jun", "Jul", "Ago", "Sep", "Oct", "Nov", "Dic"]

PRESETS = {
    "casa": {
        "alias": "casa",
        "name": "Nunoa (Casa)",
        "region": "Santiago Oriente",
        "coord": (-33.45, -70.60),
        "mode": "urban",
    },
    "trabajo": {
        "alias": "trabajo",
        "name": "Las Condes (Trabajo)",
        "region": "Santiago Oriente",
        "coord": (-33.40, -70.55),
        "mode": "urban",
    },
    "pie_andino": {
        "alias": "pie_andino",
        "name": "Pie Andino (La Reina)",
        "region": "Precordillera RM",
        "coord": (-33.45, -70.50),
        "mode": "urban",
    },
    "poniente": {
        "alias": "poniente",
        "name": "Santiago Centro / Poniente",
        "region": "Valle Central RM",
        "coord": (-33.45, -70.65),
        "mode": "urban",
    },
    "norte": {
        "alias": "norte",
        "name": "Santiago Norte (Chicureo)",
        "region": "Chicureo / Colina",
        "coord": (-33.25, -70.70),
        "mode": "urban",
    },
    "cordillera": {
        "alias": "cordillera",
        "name": "Precordillera / Farellones",
        "region": "Cordillera Central",
        "coord": (-33.35, -70.30),
        "mode": "urban",
    },
    "maipo": {
        "alias": "maipo",
        "name": "San Jose de Maipo",
        "region": "Cajon del Maipo",
        "coord": (-33.65, -70.35),
        "mode": "urban",
    },
    "renaca": {
        "alias": "renaca",
        "name": "Renaca",
        "region": "Litoral Central • V Region",
        "coord": (-32.95, -71.55),
        "mode": "coast",
    },
    "vina": {
        "alias": "vina",
        "name": "Vina del Mar / Las Salinas",
        "region": "Litoral Central • V Region",
        "coord": (-33.00, -71.55),
        "mode": "coast",
    },
    "concon": {
        "alias": "concon",
        "name": "Concon",
        "region": "Borde Costero Norte • V Region",
        "coord": (-32.90, -71.50),
        "mode": "coast",
    },
    "quilpue": {
        "alias": "quilpue",
        "name": "Quilpue (Interior V Region)",
        "region": "Valle Marga Marga • V Region",
        "coord": (-33.05, -71.45),
        "mode": "fire",
    },
    "rancagua": {
        "alias": "rancagua",
        "name": "Rancagua",
        "region": "Valle Cachapoal",
        "coord": (-34.15, -70.75),
        "mode": "urban",
    },
    "serena": {
        "alias": "serena",
        "name": "La Serena / Coquimbo",
        "region": "Norte Chico",
        "coord": (-29.95, -71.25),
        "mode": "coast",
    },
}


def load_wn3_parquet() -> tuple[pl.DataFrame, str]:
    """Carga el snapshot local de WeatherNext 3.0 Chile Central."""
    path = Path("data/weathernext3_latest.parquet")
    if not path.exists():
        console.print("[bold red]Error:[/bold red] No existe data/weathernext3_latest.parquet. Ejecuta './weather --fetch'.")
        sys.exit(1)

    raw_df = pl.read_parquet(path)
    init_dt = raw_df["init_time"][0]
    init_str = init_dt.strftime("%Y-%m-%d %H:%M UTC") if isinstance(init_dt, datetime) else str(init_dt)[:16]
    return ensure_local_columns(raw_df), init_str


def filter_preset_df(raw_df: pl.DataFrame, preset_key: str) -> tuple[pl.DataFrame, dict]:
    """Filtra el DataFrame WN3 por las coordenadas 5 km del preset."""
    clean_key = preset_key.lower().replace("-", "_")
    preset = PRESETS.get(clean_key, PRESETS["casa"])
    la, lo = preset["coord"]
    df_loc = raw_df.filter(
        (pl.col("lat").round(2) == round(la, 2)) & (pl.col("lon").round(2) == round(lo, 2))
    ).sort("lead_time_hours")
    if len(df_loc) == 0:
        console.print(f"[bold red]Error:[/bold red] Coordenada {preset['coord']} ({preset['alias']}) ausente en Parquet. Ejecuta './weather --fetch --force'.")
        sys.exit(1)
    return df_loc, preset


def select_target_date(df: pl.DataFrame, target_date_str: str | None) -> tuple[date, list[date]]:
    """Selecciona la fecha objetivo (hoy local si está en el rango, o el primer día completo)."""
    all_dates = sorted(df["fecha_local"].unique().to_list())
    if not all_dates:
        console.print("[bold red]Error:[/bold red] Dataset vacío.")
        sys.exit(1)

    now_local = (datetime.now() + SANTIAGO_TZ_OFFSET).date()
    if target_date_str:
        try:
            d = datetime.strptime(target_date_str, "%Y-%m-%d").date()
            if d in all_dates:
                return d, all_dates
        except ValueError:
            pass

    if now_local in all_dates:
        # Si quedan muy pocas horas de hoy (< 4h), avanzar al día siguiente por utilidad práctica
        today_rows = df.filter(pl.col("fecha_local") == now_local)
        if len(today_rows) >= 4:
            return now_local, all_dates
        idx = all_dates.index(now_local)
        if idx + 1 < len(all_dates):
            return all_dates[idx + 1], all_dates
    return all_dates[0], all_dates


def format_date_title(d: date) -> str:
    return f"{SPANISH_WEEKDAYS[d.weekday()]} {d.day:02d} {SPANISH_MONTHS[d.month]}"


def format_day_short(d: date) -> str:
    return f"{SPANISH_WEEKDAYS[d.weekday()]} {d.day:02d}"


def sky_tag_short(tp_mm: float, im_p90: float, tcc: float | None, lcc: float | None, hour: int) -> tuple[str, str]:
    """Etiqueta textual sobria del estado del cielo."""
    if im_p90 >= 1.5 or tp_mm >= 1.0:
        return "Lluv", "bold blue"
    if im_p90 >= 0.3 or tp_mm >= 0.2:
        return "Chub", "bold yellow"
    if hour < 7 or hour >= 20:
        if tcc is not None and tcc >= 60.0:
            return "NubN", "dim white"
        return "Desp", "bright_blue"
    if lcc is not None and lcc >= 65.0:
        return "Vag ", "white"
    if tcc is not None and tcc >= 65.0:
        return "Nubl", "white"
    if (tcc is not None and tcc >= 30.0) or (lcc is not None and lcc >= 20.0):
        return "Parc", "cyan"
    return "Sol ", "bold yellow"


def render_temp_bar(t_min: float, t_max: float, g_min: float, g_max: float, width: int = 12) -> Text:
    """Barra térmica horizontal sobria para tendencia en escritorio."""
    span = max(1.0, g_max - g_min)
    p0 = max(0.0, min(1.0, (t_min - g_min) / span))
    p1 = max(0.0, min(1.0, (t_max - g_min) / span))
    i0 = int(round(p0 * (width - 1)))
    i1 = max(i0, int(round(p1 * (width - 1))))
    bar = Text()
    for i in range(width):
        if i < i0 or i > i1:
            bar.append("─", style="dim white")
        else:
            tr = g_min + (i / max(1, width - 1)) * span
            col = "cyan" if tr < 20.0 else ("bright_yellow" if tr < 28.0 else "bright_red")
            bar.append("█", style=f"bold {col}")
    return bar


def _fire_style(level: str) -> str:
    if level == "BOTON ROJO":
        return "bold white on red"
    if "CRITICO" in level:
        return "bold red"
    if level == "ALTO":
        return "bold yellow"
    if level == "MODERADO":
        return "yellow"
    return "green"


def _fire_short(level: str) -> str:
    if level == "BOTON ROJO":
        return "BOTON ROJO"
    if "CRITICO" in level:
        return "30-30-30"
    return level


def _sleep_style(cat: str) -> str:
    if cat == "NOCHE TROPICAL":
        return "bold red"
    if cat == "CALIDO":
        return "bold yellow"
    if cat == "TEMPLADO":
        return "cyan"
    return "bold green"


def _beach_style(score: float) -> str:
    if score >= 8.5:
        return "bold green"
    if score >= 7.0:
        return "bold cyan"
    if score >= 5.5:
        return "bold yellow"
    if score >= 4.0:
        return "bright_yellow"
    return "bold red"


def _trough_style(status: str) -> str:
    if status == "DESPEJADO":
        return "bold green"
    if "QUIEBRA" in status:
        return "bold cyan"
    if "PERSISTENTE" in status:
        return "bold yellow"
    return "white"


def _print_header(preset_name: str, region: str, date_title: str, init_str: str, is_mobile: bool, subtitle: str | None = None):
    if is_mobile:
        lines = [
            f"[bold cyan]WEATHERNEXT 3.0[/bold cyan] [dim]| {subtitle or region}[/dim]",
            f"[bold white]{preset_name}[/bold white] • [bold yellow]{date_title}[/bold yellow]",
            f"[dim]Corrida {init_str[:16]} • 1h / 5km[/dim]",
        ]
        console.print(Panel("\n".join(lines), border_style="cyan", box=box.ROUNDED))
    else:
        t = Text()
        t.append(f"WEATHERNEXT 3.0 • MODO VERANO ({subtitle or region})\n", style="bold cyan")
        t.append(f"{preset_name} • {date_title}\n", style="bold yellow")
        t.append(f"Corrida: {init_str} | Grilla 5 km (T°) + 10 km (Viento/Radiacion/Nubes) | 250 miembros", style="dim")
        console.print(Panel(t, border_style="cyan", box=box.ROUNDED))


# =============================================================================
# VISTA 1: URBAN / SANTIAGO DEFAULT (./weather)
# =============================================================================
def render_urban_view(raw_df: pl.DataFrame, init_str: str, preset_key: str, is_mobile: bool, target_date_str: str | None):
    df_loc, preset = filter_preset_df(raw_df, preset_key)
    target_date, all_dates = select_target_date(df_loc, target_date_str)
    sub_today = df_loc.filter(pl.col("fecha_local") == target_date).sort("hora_local")

    hw = analyze_heatwaves_day(df_loc)
    nights = analyze_night_sleep(df_loc)
    uv = analyze_uv_proxy(sub_today)
    sport = analyze_sport_windows(sub_today)
    fire = analyze_fire_risk(sub_today)

    day_hw = hw["by_date"][target_date]
    night_info = nights["by_date"].get(target_date)
    if night_info is None and nights["nights"]:
        # Fallback si solo existe madrugada de ese día (noche anterior)
        night_info = nights["by_date"].get(target_date - timedelta(days=1))

    date_title = format_date_title(target_date)
    _print_header(preset["name"], preset["region"], date_title, init_str, is_mobile, subtitle="VERANO URBANO")

    p90_txt = f" (P90 {day_hw['t_max_p90']:.1f}C)" if day_hw["t_max_p90"] is not None else ""
    hw_tag = f"[bold red][{day_hw['heatwave_status']}][/bold red]" if day_hw["in_heatwave"] else (
        f"[bold yellow][{day_hw['heatwave_status']}][/bold yellow]" if day_hw["is_hot_day"] else "[green][NORMAL][/green]"
    )
    dur_30 = f"{day_hw['consec_ge_30']}h>=30C"
    dur_33 = f" / {day_hw['consec_ge_33']}h>=33C" if day_hw["consec_ge_33"] > 0 else ""

    term_txt = (
        f"[bold cyan]Max / Min:[/bold cyan] [bold white]{day_hw['t_max_p50']:.1f}C[/bold white]{p90_txt} / {day_hw['t_min_p50']:.1f}C\n"
        f"[bold cyan]Peak / Dur:[/bold cyan] {day_hw['hora_peak_clt']:02d}:00 CLT • {dur_30}{dur_33}\n"
        f"[bold cyan]Estado DMC:[/bold cyan] {hw_tag} [dim](umb {day_hw['threshold_c']:.1f}C)[/dim]"
    )

    if night_info:
        n_style = _sleep_style(night_info["category"])
        n_wave = " [bold red][OLA NOCT][/bold red]" if night_info["in_night_heatwave"] else ""
        sleep_txt = (
            f"[bold cyan]T 23h / Min:[/bold cyan] [bold white]{night_info['t_bedtime']:.1f}C[/bold white] / [bold white]{night_info['t_min_night']:.1f}C[/bold white]\n"
            f"[bold cyan]Sueno:[/bold cyan] [{n_style}][{night_info['category']}][/{n_style}]{n_wave}\n"
            f"[bold cyan]Ventilacion:[/bold cyan] {night_info['vent_window']} • {night_info['wind_label']} ({night_info['night_wind_kmh']:.0f}k)"
        )
    else:
        sleep_txt = "[dim]Sin ventana nocturna completa para esta fecha[/dim]"

    uv_ext = uv["extreme_window"] or "Sin UV>=8"
    uv_style = "bold red" if uv["uv_peak"] >= 11 else ("bold yellow" if uv["uv_peak"] >= 8 else "green")
    am_w = sport["morning_window"] or "Sin bloque <=23C"
    pm_w = sport["evening_window"] or "Sin bloque <=25C"
    sport_txt = (
        f"[bold cyan]Deporte AM:[/bold cyan] {am_w}\n"
        f"[bold cyan]Deporte PM:[/bold cyan] {pm_w}\n"
        f"[bold cyan]UV Peak:[/bold cyan] [{uv_style}]UV ~{uv['uv_peak']}[/{uv_style}] ({uv['ssrd_max_wm2']:.0f} W/m2 • {uv_ext})"
    )

    f_style = _fire_style(fire["level"])
    puelche_txt = " | [bold red]PUELCHE[/bold red]" if fire["puelche_detected"] else ""
    noc_rec_txt = " | [bold red]Sin recup noc[/bold red]" if fire["no_night_recovery"] else ""
    fire_txt = (
        f"[bold cyan]Nivel:[/bold cyan] [{f_style}][{_fire_short(fire['level'])}][/{f_style}]"
        f" • 30-30-30: {fire['hours_30_30_30']}h{puelche_txt}\n"
        f"[bold cyan]HR min / VPD:[/bold cyan] {fire['hr_min_pct']:.0f}% / {fire['vpd_max_kpa']:.2f} kPa{noc_rec_txt}\n"
        f"[bold cyan]Rafagas:[/bold cyan] {fire['max_gust_10m_kmh']:.0f}k (10m) / {fire['max_gust_100m_kmh']:.0f}k (100m)"
    )

    if is_mobile:
        console.print(Panel(term_txt, title="TERMICO DIURNO", border_style="yellow", box=box.ROUNDED))
        console.print(Panel(sleep_txt, title="NOCHE & SUENO", border_style="bright_blue", box=box.ROUNDED))
        console.print(Panel(sport_txt, title="DEPORTE & UV", border_style="green", box=box.ROUNDED))
        console.print(Panel(fire_txt, title="RIESGO INCENDIOS", border_style="red" if fire["hours_30_30_30"] > 0 else "cyan", box=box.ROUNDED))
    else:
        g1 = Table.grid(expand=True, padding=(0, 1))
        g1.add_column(ratio=1)
        g1.add_column(ratio=1)
        g1.add_row(
            Panel(term_txt, title="BLOQUE TERMICO DIURNO", border_style="yellow", box=box.ROUNDED),
            Panel(sleep_txt, title="NOCHE, SUENO & VENTILACION", border_style="bright_blue", box=box.ROUNDED),
        )
        g1.add_row(
            Panel(sport_txt, title="DEPORTE & RADIACION UV", border_style="green", box=box.ROUNDED),
            Panel(fire_txt, title="RIESGO DE INCENDIOS", border_style="red" if fire["hours_30_30_30"] > 0 else "cyan", box=box.ROUNDED),
        )
        console.print(g1)

    # Tabla horaria compacta (08:00 a 22:00)
    hr_rows = [r for r in sub_today.iter_rows(named=True) if 8 <= int(r["hora_local"]) <= 22]
    if not hr_rows:
        hr_rows = list(sub_today.iter_rows(named=True))

    if is_mobile:
        ht = Table(title=f"HORARIO • {date_title}", box=box.SIMPLE, header_style="bold cyan", padding=(0, 0), expand=True)
        ht.add_column("Hr", width=3, no_wrap=True)
        ht.add_column("Ciel", width=4, no_wrap=True)
        ht.add_column("T°", justify="right", width=4, no_wrap=True)
        ht.add_column("HR%", justify="right", width=4, no_wrap=True)
        ht.add_column("Vto/R", justify="right", width=7, no_wrap=True)
        ht.add_column("UV", justify="right", width=3, no_wrap=True)

        for r in hr_rows:
            h = int(r["hora_local"])
            sky, sky_st = sky_tag_short(r["tp_1h_mean_mm"], r["imerg_1h_p90_mm"], r.get("tcc_p50_pct"), r.get("lcc_p50_pct"), h)
            t_c = float(r["temp_5km_p50_c"])
            td_c = float(r["dewpoint_2m_p50_c"]) if r.get("dewpoint_2m_p50_c") is not None else (t_c - 12.0)
            hr_pct = int(round(calc_relative_humidity(t_c, td_c)))
            uv_h = calc_uv_approx(float(r.get("ssrd_1h_p50_wm2") or 0.0))
            uv_st = "bold red" if uv_h >= 8 else ("yellow" if uv_h >= 6 else "dim")
            ht.add_row(
                f"{h:02d}",
                Text(sky, style=sky_st),
                f"{t_c:.0f}°",
                f"{hr_pct}%",
                f"{r['wind_10m_p50_kmh']:.0f}/{r['wind_10m_p90_kmh']:.0f}",
                Text(str(uv_h), style=uv_st),
            )
        console.print(ht)
    else:
        ht = Table(title=f"DETALLE HORARIO • {date_title}", box=box.SIMPLE_HEAVY, header_style="bold cyan", padding=(0, 1), expand=True)
        ht.add_column("Hora", width=6, no_wrap=True)
        ht.add_column("Cielo", width=6, no_wrap=True)
        ht.add_column("T° 5km", justify="right", width=8, no_wrap=True)
        ht.add_column("HR", justify="right", width=6, no_wrap=True)
        ht.add_column("Vto / Raf", justify="right", width=13, no_wrap=True)
        ht.add_column("Dir", justify="center", width=5, no_wrap=True)
        ht.add_column("SSRD / UV", justify="right", width=13, no_wrap=True)
        for r in hr_rows:
            h = int(r["hora_local"])
            sky, sky_st = sky_tag_short(r["tp_1h_mean_mm"], r["imerg_1h_p90_mm"], r.get("tcc_p50_pct"), r.get("lcc_p50_pct"), h)
            t_c = float(r["temp_5km_p50_c"])
            td_c = float(r["dewpoint_2m_p50_c"]) if r.get("dewpoint_2m_p50_c") is not None else (t_c - 12.0)
            hr_pct = int(round(calc_relative_humidity(t_c, td_c)))
            ssrd = float(r.get("ssrd_1h_p50_wm2") or 0.0)
            uv_h = calc_uv_approx(ssrd)
            dir_c = wind_dir_to_cardinal(r.get("wind_dir_10m_deg"))
            ht.add_row(
                f"{h:02d}:00",
                Text(sky, style=sky_st),
                f"{t_c:.1f}C",
                f"{hr_pct}%",
                f"{r['wind_10m_p50_kmh']:.0f}/{r['wind_10m_p90_kmh']:.0f} km/h",
                dir_c,
                f"{ssrd:.0f}W (UV{uv_h})",
            )
        console.print(ht)

    # Tendencia 7 días
    g_min = min(d["t_min_p50"] for d in hw["days"])
    g_max = max(d["t_max_p50"] for d in hw["days"])

    if is_mobile:
        tt = Table(title="TENDENCIA 7 DIAS", box=box.SIMPLE, header_style="bold magenta", padding=(0, 0), expand=True)
        tt.add_column("Dia", width=7, no_wrap=True)
        tt.add_column("Min..Max", justify="center", width=9, no_wrap=True)
        tt.add_column("Noc", justify="center", width=7, no_wrap=True)
        tt.add_column("Estado", justify="right", width=13, no_wrap=True)
        for d_info in hw["days"]:
            d = d_info["date"]
            sub_d = df_loc.filter(pl.col("fecha_local") == d)
            f_d = analyze_fire_risk(sub_d)
            n_d = nights["by_date"].get(d)
            noc_str = f"{n_d['t_min_night']:.0f}C" if n_d else "-"
            if d_info["in_heatwave"]:
                st_txt = Text(f"OLA {d_info['heatwave_day_idx']}/{d_info['heatwave_streak_len']}", style="bold red")
            elif f_d["hours_30_30_30"] > 0:
                st_txt = Text(_fire_short(f_d["level"]), style=_fire_style(f_d["level"]))
            elif d_info["is_hot_day"]:
                st_txt = Text("PICO", style="bold yellow")
            else:
                st_txt = Text(_fire_short(f_d["level"]), style=_fire_style(f_d["level"]))
            tt.add_row(format_day_short(d), f"{d_info['t_min_p50']:.0f}..{d_info['t_max_p50']:.0f}C", noc_str, st_txt)
        console.print(tt)
    else:
        tt = Table(title="TENDENCIA 7 DIAS • OLAS DE CALOR, SUENO & INCENDIOS", box=box.SIMPLE_HEAVY, header_style="bold magenta", padding=(0, 1), expand=True)
        tt.add_column("Dia", width=8, no_wrap=True)
        tt.add_column("Min", justify="right", width=5, no_wrap=True)
        tt.add_column("Rango", justify="center", width=14, no_wrap=True)
        tt.add_column("Max", justify="left", width=6, no_wrap=True)
        tt.add_column("Sueno Noc", justify="center", width=16, no_wrap=True)
        tt.add_column("DMC / Incendio", justify="right", width=22, no_wrap=True)
        for d_info in hw["days"]:
            d = d_info["date"]
            sub_d = df_loc.filter(pl.col("fecha_local") == d)
            f_d = analyze_fire_risk(sub_d)
            n_d = nights["by_date"].get(d)
            noc_str = f"{n_d['t_min_night']:.0f}C {n_d['category'][:7]}" if n_d else "-"
            bar = render_temp_bar(d_info["t_min_p50"], d_info["t_max_p50"], g_min, g_max, width=12)
            tag = f"{d_info['heatwave_status']} | {_fire_short(f_d['level'])}"
            tt.add_row(format_day_short(d), f"{d_info['t_min_p50']:.0f}C", bar, f"{d_info['t_max_p50']:.0f}C", noc_str, tag)
        console.print(tt)


# =============================================================================
# VISTA 2: COSTA V REGION (--renaca / --vina / --concon)
# =============================================================================
def render_coast_view(raw_df: pl.DataFrame, init_str: str, preset_key: str, is_mobile: bool, target_date_str: str | None):
    df_loc, preset = filter_preset_df(raw_df, preset_key)
    target_date, all_dates = select_target_date(df_loc, target_date_str)
    sub_today = df_loc.filter(pl.col("fecha_local") == target_date).sort("hora_local")

    beach = analyze_renaca_beach(sub_today)
    trough = detect_coastal_trough(sub_today)
    uv = analyze_uv_proxy(sub_today)
    date_title = format_date_title(target_date)

    _print_header(preset["name"], preset["region"], date_title, init_str, is_mobile, subtitle="INDICE PLAYERO HUMBOLDT")

    sc = beach["score"]
    b_style = _beach_style(sc)
    filled = int(round(sc))
    bar_str = "█" * filled + "░" * (10 - filled)
    pen = beach["penalties"]

    t_min = float(sub_today["temp_5km_p50_c"].min())
    t_max = float(sub_today["temp_5km_p50_c"].max())
    clear_txt = f"Despeja ~{trough['clearing_hour']:02d}:00" if trough["clearing_hour"] is not None else "Sin quiebre claro"
    win_txt = beach["best_window"]["label"] if beach["best_window"] else "Sin ventana >=3h"

    summary_txt = (
        f"[bold cyan]INDICE RENACA:[/bold cyan] [{b_style}]{sc:.1f}/10 [{beach['label']}][/{b_style}]\n"
        f"[{b_style}][{bar_str}][/{b_style}] [dim]T-{pen['temp']:.1f} V-{pen['wind']:.1f} N-{pen['cloud']:.1f} L-{pen['rain']:.1f}[/dim]\n"
        f"[bold cyan]Vaguada:[/bold cyan] [{_trough_style(trough['status'])}][{trough['status']}][/{_trough_style(trough['status'])}] ({clear_txt})\n"
        f"[bold cyan]LCC AM/PM:[/bold cyan] {trough['lcc_am_pct']:.0f}% -> {trough['lcc_pm_pct']:.0f}% • FDIR PM: {trough['fdir_pm_wm2']:.0f} W/m2\n"
        f"[bold cyan]Mejor Bloque:[/bold cyan] {win_txt}\n"
        f"[bold cyan]Viento / UV:[/bold cyan] {beach['surada_text']} • UV ~{uv['uv_peak']} | T° {t_min:.0f}..{t_max:.0f}C"
    )
    console.print(Panel(summary_txt, title="CONDICION PLAYA & VAGUADA COSTERA", border_style="cyan", box=box.ROUNDED))

    # Tabla horaria 10:00-19:00 CLT
    hr_rows = [r for r in sub_today.iter_rows(named=True) if 10 <= int(r["hora_local"]) <= 19]
    if not hr_rows:
        hr_rows = list(sub_today.iter_rows(named=True))

    ht = Table(
        title=f"HORARIO PLAYA 10-19h • {date_title}",
        box=box.SIMPLE if is_mobile else box.SIMPLE_HEAVY,
        header_style="bold cyan",
        padding=(0, 0 if is_mobile else 1),
        expand=True,
    )
    ht.add_column("Hora", width=5 if is_mobile else 6, no_wrap=True)
    ht.add_column("T°", justify="right", width=4 if is_mobile else 7, no_wrap=True)
    ht.add_column("Vto/Raf", justify="right", width=9 if is_mobile else 13, no_wrap=True)
    ht.add_column("LCC%", justify="right", width=5 if is_mobile else 7, no_wrap=True)
    ht.add_column("Score", justify="right", width=7 if is_mobile else 14, no_wrap=True)

    for r in hr_rows:
        h = int(r["hora_local"])
        h_eval = beach["hourly"].get(h)
        h_sc = h_eval["score"] if h_eval else 0.0
        h_st = _beach_style(h_sc)
        lcc_v = r.get("lcc_p50_pct")
        lcc_s = f"{lcc_v:.0f}%" if lcc_v is not None else "-"
        t_s = f"{r['temp_5km_p50_c']:.0f}°" if is_mobile else f"{r['temp_5km_p50_c']:.1f}C"
        v_s = f"{r['wind_10m_p50_kmh']:.0f}/{r['wind_10m_p90_kmh']:.0f}k"
        sc_s = f"{h_sc:.1f}" if is_mobile else f"{h_sc:.1f}/10 ({h_eval['label'][:6]})"
        ht.add_row(f"{h:02d}:00", t_s, v_s, lcc_s, Text(sc_s, style=h_st))
    console.print(ht)

    # Tendencia 7 días costa
    tt = Table(
        title="TENDENCIA 7 DIAS COSTA",
        box=box.SIMPLE if is_mobile else box.SIMPLE_HEAVY,
        header_style="bold magenta",
        padding=(0, 0 if is_mobile else 1),
        expand=True,
    )
    tt.add_column("Dia", width=7 if is_mobile else 9, no_wrap=True)
    tt.add_column("T°", justify="center", width=8 if is_mobile else 11, no_wrap=True)
    tt.add_column("Vaguada", justify="left", width=11 if is_mobile else 25, no_wrap=True)
    tt.add_column("Idx", justify="right", width=6 if is_mobile else 14, no_wrap=True)

    for d in all_dates:
        sub_d = df_loc.filter(pl.col("fecha_local") == d)
        b_d = analyze_renaca_beach(sub_d)
        v_d = detect_coastal_trough(sub_d)
        d_tmin = float(sub_d["temp_5km_p50_c"].min())
        d_tmax = float(sub_d["temp_5km_p50_c"].max())
        vag_str = v_d["short_tag"] if is_mobile else (
            f"{v_d['status']} ({v_d['clearing_hour']:02d}h)" if v_d["clearing_hour"] else v_d["status"]
        )
        idx_str = f"{b_d['score']:.1f}" if is_mobile else f"{b_d['score']:.1f}/10 {b_d['label'][:6]}"
        tt.add_row(
            format_day_short(d),
            f"{d_tmin:.0f}..{d_tmax:.0f}°",
            Text(vag_str, style=_trough_style(v_d["status"])),
            Text(idx_str, style=_beach_style(b_d["score"])),
        )
    console.print(tt)


# =============================================================================
# VISTA 3: INCENDIOS (--quilpue / --incendios)
# =============================================================================
def render_fire_view(raw_df: pl.DataFrame, init_str: str, focus_key: str, is_mobile: bool, target_date_str: str | None):
    focus_df, focus_preset = filter_preset_df(raw_df, focus_key)
    target_date, all_dates = select_target_date(focus_df, target_date_str)
    date_title = format_date_title(target_date)

    _print_header(focus_preset["name"], "Monitor Forestal Chile Central", date_title, init_str, is_mobile, subtitle="ALERTA INCENDIOS")

    monitor_keys = ["quilpue", "vina", "pie_andino", "casa"]
    if focus_key not in monitor_keys:
        monitor_keys.insert(0, focus_key)

    short_zone = {
        "quilpue": "Quilpue",
        "vina": "Vina/Sal",
        "pie_andino": "PieAndino",
        "casa": "Stgo/Nunoa",
        "concon": "Concon",
        "renaca": "Renaca",
    }

    mt = Table(
        title=f"MONITOR MULTIZONA • {date_title}",
        box=box.SIMPLE if is_mobile else box.SIMPLE_HEAVY,
        header_style="bold red",
        padding=(0, 0 if is_mobile else 1),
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
        mt.add_column("Zona", width=22, no_wrap=True)
        mt.add_column("Nivel Alerta", width=18, no_wrap=True)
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
        if is_mobile:
            z_lbl = f">{short_zone.get(mk, mk[:9])}" if mk == focus_key else f" {short_zone.get(mk, mk[:9])}"
            mt.add_row(
                z_lbl,
                Text(_fire_short(f_m["level"]), style=_fire_style(f_m["level"])),
                f"{f_m['hours_30_30_30']}h",
                f"{f_m['vpd_max_kpa']:.1f}",
                f"{f_m['hr_min_pct']:.0f}/{hr_noc}",
                f"{f_m['max_gust_10m_kmh']:.0f}k",
            )
        else:
            puel = "SI" if f_m["puelche_detected"] else ("NO" if f_m["has_wind_vectors"] else "N/D")
            mt.add_row(
                f"{'> ' if mk == focus_key else '  '}{p_m['name']}",
                Text(f_m["level"], style=_fire_style(f_m["level"])),
                f"{f_m['hours_30_30_30']}h",
                f"{f_m['vpd_max_kpa']:.2f} kPa",
                f"{f_m['hr_min_pct']:.0f}% / {hr_noc}",
                f"{f_m['max_gust_10m_kmh']:.0f}/{f_m['max_gust_100m_kmh']:.0f}k",
                Text(puel, style="bold red" if puel == "SI" else "dim"),
            )
    console.print(mt)

    if focus_fire:
        puel_txt = "ACTIVO (Este/NE < -2 m/s)" if focus_fire["puelche_detected"] else (
            "Sin componente Este seca" if focus_fire["has_wind_vectors"] else "Sin vector u/v"
        )
        noc_txt = f"{focus_fire['hr_night_max_pct']:.0f}% ({'SIN RECUPERACION <45%' if focus_fire['no_night_recovery'] else 'Recupera OK'})" if focus_fire["hr_night_max_pct"] is not None else "-"
        det = (
            f"[bold cyan]Nivel {focus_preset['name']}:[/bold cyan] [{_fire_style(focus_fire['level'])}][{focus_fire['level']}][/{_fire_style(focus_fire['level'])}]\n"
            f"[bold cyan]T max / HR min:[/bold cyan] {focus_fire['t_max_c']:.1f}C / {focus_fire['hr_min_pct']:.0f}% • VPD max: {focus_fire['vpd_max_kpa']:.2f} kPa\n"
            f"[bold cyan]HR Nocturna (00-07h):[/bold cyan] {noc_txt}\n"
            f"[bold cyan]Regla 30-30-30:[/bold cyan] {focus_fire['hours_30_30_30']}h • [bold cyan]Puelche:[/bold cyan] {puel_txt}"
        )
        panel_title = f"FOCO: {short_zone.get(focus_key, focus_key.upper())}" if is_mobile else f"DIAGNOSTICO FOCO: {focus_preset['name'].upper()}"
        console.print(Panel(det, title=panel_title, border_style="red" if focus_fire["hours_30_30_30"] > 0 else "yellow", box=box.ROUNDED))

    # Tendencia 7 días en el foco
    ft = Table(
        title=f"PROYECCION 7 DIAS INCENDIOS • {focus_preset['name']}",
        box=box.SIMPLE if is_mobile else box.SIMPLE_HEAVY,
        header_style="bold yellow",
        padding=(0, 0 if is_mobile else 1),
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
            f"{f_d['t_max_c']:.0f}C",
            f"{f_d['hr_min_pct']:.0f}%",
            f"{f_d['vpd_max_kpa']:.1f}",
            f"{f_d['hours_30_30_30']}h",
            Text(al_str, style=_fire_style(f_d["level"])),
        )
    console.print(ft)


# =============================================================================
# VISTA 4: COMPARATIVA 7 DIAS SANTIAGO vs RENACA (--escape / --costa)
# =============================================================================
def _compute_escape_verdict(stgo_tmax: float, stgo_night_min: float | None, in_hw: bool, beach: dict, trough: dict) -> tuple[str, str]:
    """Veredicto automático sobrio para planificar escapada Santiago -> Reñaca."""
    if trough["status"] == "VAGUADA PERSISTENTE" or beach["penalties"]["cloud"] >= 3.0:
        return "VAGUADA", "bold yellow"
    if beach["surada_from_hour"] is not None and beach["score"] < 7.0:
        return "VIENTO", "bold yellow"
    if beach["score"] >= 7.5:
        if in_hw or stgo_tmax >= 30.0 or (stgo_night_min is not None and stgo_night_min >= 17.0):
            return "ESCAPAR", "bold green"
        return "PLAYA OK", "bold cyan"
    if beach["penalties"]["wind"] >= 1.8:
        return "VIENTO", "bold yellow"
    return "QUEDARSE", "dim white"


def render_escape_view(raw_df: pl.DataFrame, init_str: str, is_mobile: bool):
    df_stgo, _ = filter_preset_df(raw_df, "casa")
    df_ren, _ = filter_preset_df(raw_df, "renaca")

    hw_stgo = analyze_heatwaves_day(df_stgo)
    nights_stgo = analyze_night_sleep(df_stgo)

    all_dates = sorted(set(df_stgo["fecha_local"].unique().to_list()) & set(df_ren["fecha_local"].unique().to_list()))
    range_title = f"{format_day_short(all_dates[0])} - {format_day_short(all_dates[-1])}" if all_dates else "7 Dias"
    _print_header("Santiago vs Renaca", "Comparativa Costa-Interior 7d", range_title, init_str, is_mobile, subtitle="PLAN ESCAPE")

    if is_mobile:
        et = Table(
            title="STGO vs RENACA (7 DIAS)",
            box=box.SIMPLE,
            header_style="bold cyan",
            padding=(0, 1),
            pad_edge=False,
            expand=True,
        )
        et.add_column("Dia", width=6, no_wrap=True)
        et.add_column("STGO", justify="center", width=7, no_wrap=True)
        et.add_column("RENACA", justify="left", width=16, no_wrap=True)
        et.add_column("Plan", justify="right", width=8, no_wrap=True)
    else:
        et = Table(
            title="COMPARATIVA 7 DIAS: SANTIAGO (CASA) vs RENACA",
            box=box.SIMPLE_HEAVY,
            header_style="bold cyan",
            padding=(0, 1),
            expand=True,
        )
        et.add_column("Dia", width=7, no_wrap=True)
        et.add_column("STGO Max/P90", justify="right", width=12, no_wrap=True)
        et.add_column("STGO Noche", justify="center", width=14, no_wrap=True)
        et.add_column("REN Max", justify="right", width=7, no_wrap=True)
        et.add_column("Idx", justify="center", width=7, no_wrap=True)
        et.add_column("Vaguada Costera", justify="left", width=22, no_wrap=True)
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
        plan, plan_st = _compute_escape_verdict(s_day["t_max_p50"], n_min, s_day["in_heatwave"], b_ren, v_ren)

        if plan in ("ESCAPAR", "PLAYA OK") and b_ren["score"] > best_escape_score:
            best_escape_score = b_ren["score"]
            best_escape_day = (d, b_ren, v_ren, s_day)

        if is_mobile:
            noc_s = f"{n_min:.0f}" if n_min is not None else "-"
            stgo_cell = f"{s_day['t_max_p50']:.0f}/{noc_s}C"
            vag_s = v_ren["short_tag"][:7]
            ren_cell = f"{r_tmax:.0f}C {b_ren['score']:.1f} {vag_s}"
            et.add_row(
                format_day_short(d),
                stgo_cell,
                ren_cell,
                Text(plan, style=plan_st),
            )
        else:
            p90_s = f"/{s_day['t_max_p90']:.0f}" if s_day["t_max_p90"] is not None else ""
            noc_s = f"{n_min:.0f}C ({n_day['category'][:6]})" if n_day else "-"
            vag_s = f"{v_ren['status'][:14]}" + (f" {v_ren['clearing_hour']:02d}h" if v_ren["clearing_hour"] else "")
            sur_s = f"desde {b_ren['surada_from_hour']:02d}h" if b_ren["surada_from_hour"] else "Calma"
            et.add_row(
                format_day_short(d),
                f"{s_day['t_max_p50']:.0f}{p90_s}C",
                noc_s,
                f"{r_tmax:.0f}C",
                Text(f"{b_ren['score']:.1f}/10", style=_beach_style(b_ren["score"])),
                Text(vag_s, style=_trough_style(v_ren["status"])),
                sur_s,
                Text(plan, style=plan_st),
            )
    console.print(et)

    if best_escape_day:
        bd, bb, bv, bs = best_escape_day
        bw_txt = bb["best_window"]["label"] if bb["best_window"] else f"{bb['score']:.1f}/10"
        note = (
            f"[bold green]MEJOR DIA ESCAPE:[/bold green] {format_date_title(bd)} • "
            f"Stgo {bs['t_max_p50']:.0f}C vs Renaca {bw_txt} ({bv['short_tag']})"
        )
    else:
        note = "[yellow]Sin ventana costera >= 7.5/10 en los proximos 7 dias.[/yellow]"
    console.print(Panel(note, border_style="green" if best_escape_day else "yellow", box=box.ROUNDED))


def main():
    parser = argparse.ArgumentParser(description="Weather App TUI — Modo Verano Chile Central (WeatherNext 3.0)")
    parser.add_argument("--mobile", "-m", action="store_true", help="Formato optimizado para celular (<50 columnas)")
    parser.add_argument("--desktop", action="store_true", help="Formato amplio para escritorio (>=96 columnas)")
    parser.add_argument("--date", "-d", help="Fecha específica a consultar (YYYY-MM-DD)", default=None)
    parser.add_argument("--fetch", action="store_true", help="Extraer corrida WN3 de 168h antes de mostrar")
    parser.add_argument("--force", action="store_true", help="Forzar re-descarga BQ aunque ya exista en disco")
    parser.add_argument("--source", choices=["bq", "zarr"], default=None, help="Backend de extracción: bq o zarr")

    # Vistas dedicadas
    parser.add_argument("--escape", "--costa", dest="escape", action="store_true", help="Comparativa 7 días Santiago vs Reñaca")
    parser.add_argument("--incendios", action="store_true", help="Panel dedicado de riesgo de incendios forestales")

    # Ubicaciones Chile Central
    parser.add_argument("--casa", action="store_true", help="Ñuñoa (Casa) - Default")
    parser.add_argument("--trabajo", action="store_true", help="Las Condes (Trabajo)")
    parser.add_argument("--pie-andino", action="store_true", help="Pie Andino (La Reina)")
    parser.add_argument("--poniente", action="store_true", help="Santiago Centro / Poniente")
    parser.add_argument("--norte", action="store_true", help="Santiago Norte (Chicureo)")
    parser.add_argument("--cordillera", action="store_true", help="Precordillera / Farellones")
    parser.add_argument("--maipo", action="store_true", help="San José de Maipo")
    parser.add_argument("--renaca", action="store_true", help="Reñaca (Índice Playero + Vaguada)")
    parser.add_argument("--vina", action="store_true", help="Viña del Mar / Las Salinas")
    parser.add_argument("--concon", action="store_true", help="Concón")
    parser.add_argument("--quilpue", action="store_true", help="Quilpué (Monitor de Incendios)")
    parser.add_argument("--lugar", "-l", help="Alias de ubicación", default=None)

    args = parser.parse_args()

    if args.fetch:
        from query_weathernext3 import extract_weathernext3_entry
        extract_weathernext3_entry(hours=168, source=args.source, force=args.force)

    global console
    if args.mobile:
        is_mobile = True
        console = Console(width=48, height=console.size.height or 45)
    elif args.desktop:
        is_mobile = False
        console = Console(width=max(108, console.width or 108), height=console.size.height or 45)
    else:
        detected_w = console.width or 80
        is_mobile = detected_w < 60
        target_w = 48 if is_mobile else max(108, detected_w)
        console = Console(width=target_w, height=console.size.height or 45)

    raw_df, init_str = load_wn3_parquet()

    if args.escape:
        render_escape_view(raw_df, init_str, is_mobile=is_mobile)
        return

    # Resolver ubicación
    loc = "casa"
    for key in ("casa", "trabajo", "pie_andino", "poniente", "norte", "cordillera", "maipo", "renaca", "vina", "concon", "quilpue"):
        if getattr(args, key, False):
            loc = key
            break
    if loc == "casa" and args.lugar:
        loc = args.lugar.lower().replace("-", "_")

    if args.incendios or loc == "quilpue":
        focus = "quilpue" if (args.quilpue or loc == "casa") else loc
        render_fire_view(raw_df, init_str, focus_key=focus, is_mobile=is_mobile, target_date_str=args.date)
        return

    preset = PRESETS.get(loc, PRESETS["casa"])
    if preset["mode"] == "coast":
        render_coast_view(raw_df, init_str, preset_key=loc, is_mobile=is_mobile, target_date_str=args.date)
    else:
        render_urban_view(raw_df, init_str, preset_key=loc, is_mobile=is_mobile, target_date_str=args.date)


def display_weather_app(location_key: str = "casa", is_mobile: bool = True, target_date_str: str | None = None):
    """Punto de entrada programático compatible con './storm --app'."""
    global console
    target_w = 48 if is_mobile else max(96, console.width or 96)
    console = Console(width=target_w, height=console.size.height or 45)
    raw_df, init_str = load_wn3_parquet()
    loc = location_key.lower().replace("-", "_")
    preset = PRESETS.get(loc, PRESETS["casa"])
    if preset["mode"] == "fire":
        render_fire_view(raw_df, init_str, focus_key=loc, is_mobile=is_mobile, target_date_str=target_date_str)
    elif preset["mode"] == "coast":
        render_coast_view(raw_df, init_str, preset_key=loc, is_mobile=is_mobile, target_date_str=target_date_str)
    else:
        render_urban_view(raw_df, init_str, preset_key=loc, is_mobile=is_mobile, target_date_str=target_date_str)


if __name__ == "__main__":
    main()
