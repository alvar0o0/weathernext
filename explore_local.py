"""
Script de exploración y análisis offline para snapshots Parquet de WeatherNext 3.0 usando Polars.
Permite analizar datos climáticos en memoria local con costo $0 y cero llamadas a GCP.
"""

import sys
from pathlib import Path
import polars as pl


def get_target_file(custom_path: str | None = None) -> Path:
    """Obtiene la ruta del archivo Parquet a explorar (el más reciente o el especificado)."""
    if custom_path:
        path = Path(custom_path)
        if not path.exists():
            raise FileNotFoundError(f"No se encontró el archivo especificado: {path.resolve()}")
        return path

    data_dir = Path("data")
    if not data_dir.exists():
        raise FileNotFoundError("El directorio 'data/' no existe. Ejecuta primero './weather --fetch'.")

    latest = data_dir / "weathernext3_latest.parquet"
    if latest.exists():
        return latest

    parquets = sorted(list(data_dir.glob("weathernext3_*.parquet")), key=lambda p: p.stat().st_mtime, reverse=True)
    if not parquets:
        raise FileNotFoundError("No se encontraron archivos Parquet WN3 en 'data/'.")

    return parquets[0]


def explore_parquet(file_path: Path):
    print("\n=======================================================")
    print(" EXPLORADOR OFFLINE DE WEATHERNEXT 3.0 (Polars Engine)")
    print("=======================================================")
    print(f" Archivo analizado: {file_path.resolve()}")
    print(f" Tamano en disco:   {file_path.stat().st_size / 1024:.2f} KB\n")

    df = pl.read_parquet(file_path)

    print(f" Dimensiones: {df.shape[0]} filas x {df.shape[1]} columnas")
    print(" Esquema de columnas:")
    for col_name, dtype in df.schema.items():
        print(f"   * {col_name:24} -> {dtype}")

    print("\n--- Resumen Estadistico de Variables Fisicas ---")
    numeric_cols = [
        c for c in [
            "temp_5km_p50_c",
            "temp_5km_p90_c",
            "tp_1h_mean_mm",
            "imerg_1h_p90_mm",
            "pressure_p50_hpa",
            "wind_10m_p50_kmh",
            "wind_10m_p90_kmh",
            "wind_100m_p90_kmh",
            "lcc_p50_pct",
            "ssrd_1h_p50_wm2",
        ] if c in df.columns
    ]
    if numeric_cols:
        stats = df.select(
            [pl.col(c).mean().round(2).alias(f"{c}_media") for c in numeric_cols]
            + [pl.col(c).min().round(2).alias(f"{c}_min") for c in numeric_cols]
            + [pl.col(c).max().round(2).alias(f"{c}_max") for c in numeric_cols]
        )
        print(stats)

    if "lat" in df.columns and "lon" in df.columns:
        coords = df.select(["lat", "lon"]).unique().sort(["lat", "lon"], descending=[True, False])
        print(f"\n Coordenadas disponibles ({len(coords)} nodos):")
        for r in coords.iter_rows(named=True):
            print(f"   - ({r['lat']:.2f}, {r['lon']:.2f})")

    if "lead_time_hours" in df.columns:
        print(
            f"\n Horizonte horario: {df['lead_time_hours'].min()}h a {df['lead_time_hours'].max()}h "
            f"({df['lead_time_hours'].n_unique()} pasos)"
        )

    print("\n--- Primeras 5 filas del Dataset ---")
    print(df.head(5))
    print("\n[OK] Exploracion completada 100% offline (Costo $0 GCP).")


def main():
    target = sys.argv[1] if len(sys.argv) > 1 else None
    try:
        path = get_target_file(target)
        explore_parquet(path)
    except Exception as e:
        print(f"[ERROR] Error en exploracion: {e}", file=sys.stderr)


if __name__ == "__main__":
    main()
