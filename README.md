# WeatherNext 3.0 Analytics Pipeline — Chile Central

[![Python 3.14+](https://img.shields.io/badge/python-3.14+-blue.svg)](https://www.python.org/)
[![uv](https://img.shields.io/badge/package%20manager-uv-purple.svg)](https://github.com/astral-sh/uv)
[![Polars](https://img.shields.io/badge/engine-Polars-orange.svg)](https://pola.rs/)
[![Rich](https://img.shields.io/badge/TUI-Rich-cyan.svg)](https://rich.readthedocs.io/)
[![Google DeepMind](https://img.shields.io/badge/model-WeatherNext%203.0-blue.svg)](https://deepmind.google/)
[![Metodología](https://img.shields.io/badge/methodology-A--Stack-green.svg)](references/features/README.md)

Pipeline meteorológico de alta resolución, medidor de cuota BigQuery Free Tier a costo `$0 USD` y suite CLI/TUI en terminal (**Modo Verano** y **Analizador Sinóptico**) impulsada exclusivamente por **Google DeepMind WeatherNext 3.0** (`0.05° / 5 km` y `0.1° / 10 km`, paso horario continuo de `1h`, 250 miembros).

> El respaldo histórico previo al retiro de WeatherNext 2.0, Plotly Spaghetti Plot y modo vacaciones Brasil se conserva inmutable en el tag Git `archive/wn2-and-rio-2026`.

---

## 1. Arquitectura General

```mermaid
flowchart LR
    A["BigQuery Analytics Hub\n(WeatherNext 3.0: 5 km & 10 km)"] -->|SQL Columnar + ST_DWITHIN 130/140km\nSmart Skip + Arrow| B["Data Lake Local\n(data/weathernext3_latest.parquet • 168h)"]
    Z["GCS Zarr v3 Fallback\n(libzstd HTTP Range $0)"] -.->|Fallback| B
    B -->|Carga Offline $0\nPolars| C["Motor Físico\n(summer_metrics.py)"]
    C --> D["./weather\n(Modo Verano Sobrio <50 cols)"]
    B -->|Carga Offline $0| E["./storm\n(Tablero Sinóptico WN3)"]
    A -.->|Conciliación SQLite| F["./meter\n(Free Tier 1 TB)"]
```

* **Extracción Nativa BigQuery WN3 (`query_weathernext3.py`)**: Consulta columnar de 168 horas (7 días) sobre `weathernext_3_0_0_0p05deg` y `weathernext_3_0_0_0p1deg`, con JOIN canónico entero `(i10, j10)`, percentiles extremos (`temp_5km_p90_c`, `temp_5km_p10_c`) y vectores de viento a 10m (`wind_u_10m_p50`, `wind_v_10m_p50`, `wind_dir_10m_deg`).
* **Motor Físico Puro (`summer_metrics.py`)**: Módulo desacoplado sin dependencias de UI para olas de calor diurnas (umbrales DMC), confort nocturno/sueño y ventilación natural, vaguada costera y hora de despeje, Índice Playero Reñaca/Humboldt, riesgo de incendios forestales (30-30-30, VPD, HR nocturna, Puelche), proxy UV y ventanas de deporte.
* **Interfaz Cyber Omarchy & Mobile-First (`./weather` & `./storm`)**: Paleta adaptable al tema Omarchy activo (`~/.local/state/omarchy/current/theme/colors.toml`), marcos `box.SQUARE`, sparklines térmicos, matriz horaria completa de **24 horas (`00h–23h`)**, detección automática de pantallas estrechas (`<60` cols) y vistas compactas `<50` columnas para SSH móvil.

---

## 2. Comandos Principales (A-Stack CLI)

### Salud de Cuota y Extracción
```bash
# Auditar consumo mensual BigQuery vs SQLite local:
./meter

# Extraer última corrida WN3 de 168h (Smart Skip automático si ya está en disco):
./weather --fetch
./weather --fetch --force
```

### Modo Verano (`./weather`)
```bash
# Default Santiago (Ñuñoa / Casa): calor diurno, sueño nocturno, deporte, UV e incendios
./weather
./weather -m

# Litoral Central V Región: Índice Playero Reñaca/Humboldt + Vaguada Costera + Surada
./weather -m --renaca
./weather -m --vina
./weather -m --concon

# Monitor de Incendios Forestales (Quilpué, Viña, Pie Andino, Santiago)
./weather -m --quilpue
./weather -m --incendios

# Plan Escape 7 días: comparativa lado a lado Santiago vs Reñaca
./weather -m --escape
./weather --desktop --escape
```

### Analizador Sinóptico (`./storm` o `./weather --storm`) & Exploración Offline
```bash
# Tablero sinóptico 1h/3h para Chile Central (Omarchy Cyber HUD, escritorio y móvil)
./storm
./storm -m
./storm -m --renaca
./storm --desktop --cordillera --hourly --hours 36

# También accesible directamente desde ./weather:
./weather --storm -m
./weather --storm --desktop --renaca

# Inspección estadística offline del Parquet ($0 GCP)
uv run python explore_local.py
```

---

## 3. Presets de Chile Central (5 km)

| Alias CLI | Ubicación | Coordenada `0.05°` | Rol Principal |
| :--- | :--- | :--- | :--- |
| `casa` | Ñuñoa (Casa) | `(-33.45, -70.60)` | Default urbano Santiago, olas de calor y sueño |
| `trabajo` | Las Condes | `(-33.40, -70.55)` | Santiago Oriente |
| `pie_andino` | Pie Andino (La Reina) | `(-33.45, -70.50)` | Precordillera / riesgo incendios |
| `poniente` | Santiago Centro / Poniente | `(-33.45, -70.65)` | Valle central |
| `norte` | Chicureo / Colina | `(-33.25, -70.70)` | Sector norte RM |
| `cordillera` | Farellones / Valle Nevado | `(-33.35, -70.30)` | Alta cordillera (2400m) |
| `maipo` | San José de Maipo | `(-33.65, -70.35)` | Cajón del Maipo |
| `renaca` | Reñaca | `(-32.95, -71.55)` | Playa principal / Índice Reñaca |
| `vina` | Viña del Mar / Las Salinas | `(-33.00, -71.55)` | Costa urbana / playa |
| `concon` | Concón | `(-32.90, -71.50)` | Borde costero norte / viento |
| `quilpue` | Quilpué | `(-33.05, -71.45)` | Interior V Región / monitor incendios |
| `rancagua` | Rancagua | `(-34.15, -70.75)` | Valle Cachapoal |
| `serena` | La Serena / Coquimbo | `(-29.95, -71.25)` | Norte Chico |

---

## 4. Estructura del Proyecto

```text
weathernext/
├── weather                   # Wrapper CLI Modo Verano (+ --storm)
├── weather_app.py            # Interfaz TUI Omarchy Cyber HUD (./weather)
├── summer_metrics.py         # Motor físico puro (7 módulos de verano)
├── storm                     # Wrapper CLI Analizador Sinóptico WN3
├── storm_tui.py              # Tablero sinóptico WN3 Omarchy HUD (./storm)
├── tui_common.py             # Paleta Omarchy, presets y helpers HUD compartidos
├── query_weathernext3.py     # Extractor BigQuery Analytics Hub WN3 (168h)
├── zarr_wn3_fallback.py      # Fallback GCS Zarr v3 ($0, libzstd)
├── meter / meter.py          # Conciliador de cuota Free Tier
├── usage_tracker.py          # Persistencia SQLite (data/usage.db)
├── explore_local.py          # Explorador offline Parquet
├── tests/
│   ├── test_summer_metrics.py
│   ├── test_weather_app.py
│   └── test_storm_tui.py
├── config.ini / config.example.ini
├── pyproject.toml
├── references/features/README.md
└── SPECS.md
```

---

## 5. Verificación y Tests

```bash
uv run python -m unittest discover -s tests -v
```
