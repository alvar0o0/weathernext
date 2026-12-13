#!/usr/bin/env python3
"""
Utilidades compartidas de TUI (Omarchy Cyber HUD), presets de Chile Central
y carga de snapshots Parquet WeatherNext 3.0 para ./weather y ./storm.
"""

import argparse
from datetime import date, datetime, timezone
from pathlib import Path
import sys
import tomllib

import polars as pl
from rich import box
from rich.console import Console
from rich.panel import Panel
from rich.text import Text

from summer_metrics import SANTIAGO_TZ_OFFSET, ensure_local_columns

SPANISH_WEEKDAYS = ["Lun", "Mar", "Mie", "Jue", "Vie", "Sab", "Dom"]
SPANISH_MONTHS = ["", "Ene", "Feb", "Mar", "Abr", "May", "Jun", "Jul", "Ago", "Sep", "Oct", "Nov", "Dic"]
SPARK_CHARS = "▁▂▃▄▅▆▇█"
DEFAULT_PARQUET_PATH = Path("data/weathernext3_latest.parquet")

DEFAULT_OMARCHY_PALETTE = {
    "theme_name": "cyber",
    "bg": "#1f1f28",
    "dark_bg": "#17171e",
    "fg": "#dcd7ba",
    "muted": "#54546d",
    "dim_fg": "#727169",
    "red": "#e82424",
    "yellow": "#e6c384",
    "orange": "#c17158",
    "green": "#98bb6c",
    "cyan": "#7aa89f",
    "blue": "#7fb4ca",
    "magenta": "#957fb8",
}


def load_omarchy_palette() -> dict[str, str]:
    """Lee la paleta activa de Omarchy si existe; fallback cyber Kanagawa."""
    pal = dict(DEFAULT_OMARCHY_PALETTE)
    base = Path.home() / ".local/state/omarchy/current"
    colors_path = base / "theme/colors.toml"
    name_path = base / "theme.name"

    if name_path.exists():
        try:
            tname = name_path.read_text(encoding="utf-8").strip()
            if tname:
                pal["theme_name"] = tname
        except OSError:
            pass

    if colors_path.exists():
        try:
            data = tomllib.loads(colors_path.read_text(encoding="utf-8"))
            mapping = {
                "bg": data.get("background"),
                "dark_bg": data.get("dark_background") or data.get("background"),
                "fg": data.get("foreground"),
                "muted": data.get("muted"),
                "dim_fg": data.get("dark_foreground") or data.get("muted"),
                "red": data.get("bright_red") or data.get("red"),
                "yellow": data.get("bright_yellow") or data.get("yellow"),
                "orange": data.get("orange") or data.get("yellow"),
                "green": data.get("bright_green") or data.get("green"),
                "cyan": data.get("bright_cyan") or data.get("cyan"),
                "blue": data.get("bright_blue") or data.get("blue"),
                "magenta": data.get("magenta") or data.get("bright_magenta"),
            }
            for k, v in mapping.items():
                if isinstance(v, str) and v.startswith("#"):
                    pal[k] = v
        except Exception:
            pass
    return pal


PAL = load_omarchy_palette()

# Fuente única de verdad para presets de Chile Central (celdas 0.05° / 5 km)
PRESETS = {
    "casa": {
        "alias": "casa",
        "name": "Nunoa (Casa)",
        "region": "Santiago Oriente",
        "coord": (-33.45, -70.60),
        "base_elev_m": 600.0,
        "mode": "urban",
    },
    "trabajo": {
        "alias": "trabajo",
        "name": "Las Condes (Trabajo)",
        "region": "Santiago Oriente",
        "coord": (-33.40, -70.55),
        "base_elev_m": 720.0,
        "mode": "urban",
    },
    "pie_andino": {
        "alias": "pie_andino",
        "name": "Pie Andino (La Reina)",
        "region": "Precordillera RM",
        "coord": (-33.45, -70.50),
        "base_elev_m": 950.0,
        "mode": "urban",
    },
    "las_condes_alto": {
        "alias": "las_condes_alto",
        "name": "Las Condes Alto",
        "region": "Precordillera Norte RM",
        "coord": (-33.35, -70.50),
        "base_elev_m": 1050.0,
        "mode": "urban",
    },
    "poniente": {
        "alias": "poniente",
        "name": "Santiago Centro / Poniente",
        "region": "Valle Central RM",
        "coord": (-33.45, -70.65),
        "base_elev_m": 520.0,
        "mode": "urban",
    },
    "norte": {
        "alias": "norte",
        "name": "Santiago Norte (Chicureo)",
        "region": "Chicureo / Colina",
        "coord": (-33.25, -70.70),
        "base_elev_m": 580.0,
        "mode": "urban",
    },
    "cordillera": {
        "alias": "cordillera",
        "name": "Precordillera / Farellones",
        "region": "Cordillera Central",
        "coord": (-33.35, -70.30),
        "base_elev_m": 2400.0,
        "mode": "urban",
    },
    "maipo": {
        "alias": "maipo",
        "name": "San Jose de Maipo",
        "region": "Cajon del Maipo",
        "coord": (-33.65, -70.35),
        "base_elev_m": 1050.0,
        "mode": "urban",
    },
    "renaca": {
        "alias": "renaca",
        "name": "Renaca",
        "region": "Litoral Central • V Region",
        "coord": (-32.95, -71.55),
        "base_elev_m": 25.0,
        "mode": "coast",
    },
    "vina": {
        "alias": "vina",
        "name": "Vina del Mar / Las Salinas",
        "region": "Litoral Central • V Region",
        "coord": (-33.00, -71.55),
        "base_elev_m": 20.0,
        "mode": "coast",
    },
    "concon": {
        "alias": "concon",
        "name": "Concon",
        "region": "Borde Costero Norte • V Region",
        "coord": (-32.90, -71.50),
        "base_elev_m": 30.0,
        "mode": "coast",
    },
    "quilpue": {
        "alias": "quilpue",
        "name": "Quilpue (Interior V Region)",
        "region": "Valle Marga Marga • V Region",
        "coord": (-33.05, -71.45),
        "base_elev_m": 120.0,
        "mode": "fire",
    },
    "rancagua": {
        "alias": "rancagua",
        "name": "Rancagua",
        "region": "Valle Cachapoal",
        "coord": (-34.15, -70.75),
        "base_elev_m": 500.0,
        "mode": "urban",
    },
    "serena": {
        "alias": "serena",
        "name": "La Serena / Coquimbo",
        "region": "Norte Chico",
        "coord": (-29.95, -71.25),
        "base_elev_m": 40.0,
        "mode": "coast",
    },
}

PRESET_ALIASES = {
    "nunoa": "casa",
    "las_condes": "trabajo",
}

LOCATION_FLAG_SPECS = [
    ("--casa", "casa", "Ñuñoa (Casa) - Default"),
    ("--trabajo", "trabajo", "Las Condes (Trabajo)"),
    ("--pie-andino", "pie_andino", "Pie Andino (La Reina)"),
    ("--poniente", "poniente", "Santiago Centro / Poniente"),
    ("--norte", "norte", "Santiago Norte (Chicureo)"),
    ("--cordillera", "cordillera", "Precordillera / Farellones"),
    ("--maipo", "maipo", "San José de Maipo"),
    ("--renaca", "renaca", "Reñaca (Litoral Central)"),
    ("--vina", "vina", "Viña del Mar / Las Salinas"),
    ("--concon", "concon", "Concón"),
    ("--quilpue", "quilpue", "Quilpué (Interior V Región)"),
    ("--rancagua", "rancagua", "Rancagua (Valle Cachapoal)"),
    ("--serena", "serena", "La Serena / Coquimbo"),
]


def resolve_preset_key(preset_key: str) -> str:
    """Normaliza el alias de ubicación a su clave canónica en PRESETS."""
    clean = preset_key.lower().replace("-", "_")
    clean = PRESET_ALIASES.get(clean, clean)
    return clean if clean in PRESETS else "casa"


def add_location_args(parser: argparse.ArgumentParser) -> None:
    """Agrega los flags estándar de ubicación de Chile Central a un ArgumentParser."""
    for flag, dest, help_text in LOCATION_FLAG_SPECS:
        parser.add_argument(flag, dest=dest, action="store_true", help=help_text)
    parser.add_argument(
        "--lugar",
        "-l",
        help="Alias de ubicación (casa, trabajo, pie_andino, poniente, norte, cordillera, maipo, renaca, vina, concon, quilpue, rancagua, serena)",
        default=None,
    )


def resolve_location_arg(args: argparse.Namespace) -> str:
    """Resuelve la ubicación seleccionada desde los argumentos CLI."""
    for _, dest, _ in LOCATION_FLAG_SPECS:
        if getattr(args, dest, False):
            return dest
    if getattr(args, "lugar", None):
        return resolve_preset_key(args.lugar)
    return "casa"


def create_console(
    is_mobile: bool = False,
    is_desktop: bool = False,
    current_console: Console | None = None,
) -> tuple[Console, bool]:
    """Calcula el ancho estándar (<60 cols -> móvil 48 cols; escritorio >=108 cols)."""
    base = current_console or Console()
    height = base.size.height or 45
    detected_w = base.width or 80

    if is_mobile:
        return Console(width=48, height=height), True
    if is_desktop:
        return Console(width=max(108, detected_w), height=height), False

    auto_mobile = detected_w < 60
    target_w = 48 if auto_mobile else max(108, detected_w)
    return Console(width=target_w, height=height), auto_mobile


def load_wn3_parquet(
    parquet_path: str | Path | None = None,
    out_console: Console | None = None,
) -> tuple[pl.DataFrame, str]:
    """Carga el snapshot local de WeatherNext 3.0 Chile Central."""
    path = Path(parquet_path) if parquet_path else DEFAULT_PARQUET_PATH
    c = out_console or Console()
    if not path.exists():
        c.print(f"[bold {PAL['red']}]Error:[/] No existe {path}. Ejecuta './weather --fetch' o './storm --fetch'.")
        sys.exit(1)

    raw_df = pl.read_parquet(path)
    init_dt = raw_df["init_time"][0]
    init_str = init_dt.strftime("%Y-%m-%d %H:%M UTC") if isinstance(init_dt, datetime) else str(init_dt)[:16]
    return ensure_local_columns(raw_df), init_str


def filter_preset_df(
    raw_df: pl.DataFrame,
    preset_key: str,
    out_console: Console | None = None,
) -> tuple[pl.DataFrame, dict]:
    """Filtra el DataFrame WN3 por las coordenadas 5 km del preset."""
    clean_key = resolve_preset_key(preset_key)
    preset = PRESETS[clean_key]
    la, lo = preset["coord"]
    df_loc = raw_df.filter(
        (pl.col("lat").round(2) == round(la, 2)) & (pl.col("lon").round(2) == round(lo, 2))
    ).sort("lead_time_hours")
    if len(df_loc) == 0:
        c = out_console or Console()
        c.print(
            f"[bold {PAL['red']}]Error:[/] Coordenada {preset['coord']} ({preset['alias']}) "
            f"ausente en Parquet. Ejecuta './weather --fetch --force'."
        )
        sys.exit(1)
    return df_loc, preset


def get_current_clt_time() -> datetime:
    """Retorna la fecha/hora actual en zona horaria local de Chile (UTC-3)."""
    return datetime.now(timezone(SANTIAGO_TZ_OFFSET))


def format_date_title(d: date) -> str:
    return f"{SPANISH_WEEKDAYS[d.weekday()]} {d.day:02d} {SPANISH_MONTHS[d.month]}"


def format_day_short(d: date) -> str:
    return f"{SPANISH_WEEKDAYS[d.weekday()]} {d.day:02d}"


def temp_color(t_c: float) -> str:
    if t_c >= 31.0:
        return PAL["red"]
    if t_c >= 26.0:
        return PAL["orange"]
    if t_c >= 21.0:
        return PAL["yellow"]
    if t_c >= 16.0:
        return PAL["cyan"]
    return PAL["blue"]


def badge(label: str, color: str, invert: bool = False) -> Text:
    if invert:
        return Text(f" {label} ", style=f"bold {PAL['dark_bg']} on {color}")
    return Text(f"[{label}]", style=f"bold {color}")


def panel_title(idx: str, label: str, accent: str | None = None) -> str:
    c = accent or PAL["cyan"]
    return f"[bold {c}][ {idx} // {label} ][/]"


def print_header(
    out_console: Console,
    preset_name: str,
    region: str,
    date_title: str,
    init_str: str,
    is_mobile: bool,
    subtitle: str,
    extra_meta: str | None = None,
) -> None:
    """Imprime el encabezado estándar Omarchy Cyber HUD para ./weather y ./storm."""
    now_clt = get_current_clt_time()
    clk = now_clt.strftime("%H:%M")
    if is_mobile:
        hdr = Text()
        hdr.append("◈ ", style=f"bold {PAL['cyan']}")
        hdr.append(f"{preset_name}", style=f"bold {PAL['fg']}")
        hdr.append(f"  {date_title}\n", style=f"bold {PAL['yellow']}")
        meta = f"RUN {init_str[5:16]}Z • {clk} CLT • 5km/1h"
        if extra_meta:
            meta = f"{meta} • {extra_meta}"
        hdr.append(meta, style=PAL["dim_fg"])
        out_console.print(Panel(
            hdr,
            title=panel_title("WN3", subtitle, PAL["blue"]),
            title_align="left",
            border_style=PAL["cyan"],
            box=box.SQUARE,
            padding=(0, 1),
        ))
    else:
        hdr = Text()
        hdr.append("◈ ", style=f"bold {PAL['cyan']}")
        hdr.append(f"{preset_name}", style=f"bold {PAL['fg']}")
        hdr.append(f"  //  {region}  //  ", style=PAL["dim_fg"])
        hdr.append(f"{date_title} [{clk} CLT]\n", style=f"bold {PAL['yellow']}")
        meta = f"RUN {init_str}  •  GRID 0.05°/5km + 0.1°/10km  •  250 MIEMBROS  •  THEME {PAL['theme_name'].upper()}"
        if extra_meta:
            meta = f"{meta}  •  {extra_meta}"
        hdr.append(meta, style=PAL["dim_fg"])
        out_console.print(Panel(
            hdr,
            title=panel_title("WN3", f"OMARCHY CYBER HUD • {subtitle}", PAL["blue"]),
            title_align="left",
            border_style=PAL["cyan"],
            box=box.SQUARE,
            padding=(0, 1),
        ))


def render_rain_bar(mm: float, max_scale: float = 15.0, width: int = 6) -> Text:
    """Genera una barra visual de precipitación usando la paleta Omarchy activa."""
    if mm <= 0.05:
        return Text("·" * width, style=PAL["muted"])

    ratio = min(1.0, mm / max_scale)
    filled = max(1, min(width, int(round(ratio * width))))
    bar_chars = "█" * filled + "░" * (width - filled)

    if mm < 2.0:
        style = PAL["green"]
    elif mm < 5.0:
        style = PAL["cyan"]
    elif mm < 10.0:
        style = f"bold {PAL['blue']}"
    elif mm < 16.0:
        style = f"bold {PAL['magenta']}"
    else:
        style = f"bold {PAL['red']}"

    return Text(bar_chars, style=style)
