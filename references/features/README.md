# Mapa de Funcionalidades (Feature Map) — WeatherNext

Este documento registra los flujos de usuario, componentes y comandos de verificación del proyecto **weathernext** bajo la metodología A-Stack.

---

## 1. Extractor WeatherNext 3.0 Chile Central (BigQuery Analytics Hub & Zarr v3 Fallback)
* **Descripción**: Motor único de extracción de alta resolución sobre las vistas `weathernext_3_0_0_0p1deg` (10 km sinóptico) y `weathernext_3_0_0_0p05deg` (5 km cabezal de estaciones) de Google DeepMind WeatherNext 3.0 (paso horario 1h, 250 miembros). Detecta automáticamente la última corrida sinóptica común (`00, 06, 12, 18 UTC`), aplica Smart Skip idempotente con validación de esquema/presets (bypass vía `--force`), poda espacial `ST_DWITHIN` ampliada a `130 km` (5 km) y `140 km` (10 km) cubriendo RM y V Región (`vina`, `renaca`, `concon`, `quilpue`), `INNER JOIN` canónico entero `(i10, j10)`, horizonte por defecto de **168 horas (7 días)**, y extracción de 31 columnas físicas incluyendo `temp_5km_p90_c`, `temp_5km_p10_c`, `wind_u_10m_p50`, `wind_v_10m_p50` y `wind_dir_10m_deg`. Incluye fallback a GCS Zarr v3 (`zarr_wn3_fallback.py`) a costo `$0`.
* **Componentes**: [`query_weathernext3.py`](../../query_weathernext3.py), [`zarr_wn3_fallback.py`](../../zarr_wn3_fallback.py), [`config.ini`](../../config.ini), [`config.example.ini`](../../config.example.ini), [`data/weathernext3_latest.parquet`](../../data/weathernext3_latest.parquet).
* **Comandos de Verificación**:
  ```bash
  ./weather --fetch
  ./weather --fetch --force
  uv run python query_weathernext3.py
  uv run python query_weathernext3.py --source zarr
  ```

---

## 2. Modo Verano Chile Central & Índice Playero Humboldt (`./weather`)
* **Descripción**: Interfaz CLI/TUI estilo **Omarchy Cyber HUD** (paleta dinámica leída desde `~/.local/state/omarchy/current/theme/colors.toml`, marcos `box.SQUARE`, sparklines térmicos, badges invertidos y **matriz completa de 24 horas `00h–23h`**), *mobile-first* (`<50` columnas con `-m` o terminales estrechas; vista extendida con `--desktop`) impulsada por [`summer_metrics.py`](../../summer_metrics.py). Incluye:
  * **Verano Urbano (default `casa` — Ñuñoa / Santiago)**: Olas de calor diurnas (umbrales DMC), confort nocturno/sueño + ventana de ventilación natural (`T <= 22°C`), ventanas de deporte AM/PM, proxy UV, riesgo de incendios y matriz completa de 24h.
  * **Costa V Región (`--renaca`, `--vina`, `--concon`)**: Índice Playero Reñaca/Humboldt (1.0–10.0) con desglose de penalizaciones (`T`, `V`, `N`, `L`), detector de Vaguada Costera con hora estimada de despeje, mejor bloque continuo (`>= 3h`), aviso de surada y matriz 24h (`Score` activo `10:00–19:00`).
  * **Monitor de Incendios (`--quilpue`, `--incendios`)**: Comparativa multizona (`Quilpué`, `Viña/Las Salinas`, `Pie Andino`, `Santiago`) con Regla 30-30-30, VPD (`kPa`), recuperación nocturna de HR (`00–07h`), ráfagas 10m/100m, detección Puelche/Raco (`u < -2 m/s`) y matriz horaria 24h de riesgo.
  * **Plan Escape 7 Días (`--escape` / `--costa`)**: Comparativa lado a lado Santiago vs Reñaca con veredicto automático (`ESCAPAR`, `PLAYA OK`, `VAGUADA`, `VIENTO`, `QUEDARSE`).
* **Componentes**: [`weather`](../../weather), [`weather_app.py`](../../weather_app.py), [`summer_metrics.py`](../../summer_metrics.py), [`tests/test_summer_metrics.py`](../../tests/test_summer_metrics.py), [`tests/test_weather_app.py`](../../tests/test_weather_app.py).
* **Comandos de Verificación**:
  ```bash
  ./weather -m
  ./weather -m --renaca
  ./weather -m --quilpue
  ./weather -m --incendios
  ./weather -m --escape
  ./weather --desktop --escape
  uv run python -m unittest discover -s tests -v
  ```

---

## 3. Analizador Sinóptico y Cuenca WN3 (`./storm` / `./weather --storm`)
* **Descripción**: Tablero sinóptico y topográfico exclusivo de WeatherNext 3.0 para Chile Central (RM, Precordillera, Cajón del Maipo, V Región, Rancagua y La Serena) estandarizado al estilo **Omarchy Cyber HUD** vía [`tui_common.py`](../../tui_common.py) (`box.SQUARE`, paleta dinámica Omarchy, paneles numerados, modo móvil `<50` columnas y escritorio `--desktop`). Calcula acumulados ERA5-Head e IMERG Satélite, Isoterma 0°C a 5 km, ráfagas P90 y cronograma 1h/3h desde la hora CLT actual.
* **Componentes**: [`storm`](../../storm), [`storm_tui.py`](../../storm_tui.py), [`tui_common.py`](../../tui_common.py), [`tests/test_storm_tui.py`](../../tests/test_storm_tui.py).
* **Comandos de Verificación**:
  ```bash
  ./storm
  ./storm -m
  ./storm -m --renaca
  ./storm --desktop --cordillera --hourly --hours 36
  ./weather --storm -m
  ```

---

## 4. Medidor de Consumo y Conciliación de Cuota Free Tier (`./meter`)
* **Descripción**: Medidor de doble entrada que rastrea en SQLite local (`data/usage.db`) las consultas ejecutadas y concilia automáticamente contra `INFORMATION_SCHEMA.JOBS_BY_PROJECT` en Google Cloud. Protege el límite de 1 TB mensual a costo `$0 USD`.
* **Componentes**: [`meter`](../../meter), [`meter.py`](../../meter.py), [`usage_tracker.py`](../../usage_tracker.py).
* **Comando de Verificación**:
  ```bash
  ./meter
  ```

---

## 5. Explorador Offline de Snapshots WN3
* **Descripción**: Motor analítico de costo `$0` en memoria que inspecciona el esquema de 31 columnas, resumen estadístico de variables físicas y cobertura de nodos en `data/weathernext3_latest.parquet`.
* **Componentes**: [`explore_local.py`](../../explore_local.py).
* **Comando de Verificación**:
  ```bash
  uv run python explore_local.py
  ```
