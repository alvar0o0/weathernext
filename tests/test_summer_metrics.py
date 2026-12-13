"""Tests unitarios para summer_metrics.py cubriendo los 7 dominios físicos y casos borde."""

from datetime import datetime, timedelta, timezone
import unittest

import polars as pl

from summer_metrics import (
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
    score_renaca_hour,
)


def _make_hourly_df(
    start_local: datetime,
    hours_count: int,
    temp_fn,
    dew_fn=None,
    wind_10m_fn=None,
    gust_10m_fn=None,
    gust_100m_fn=None,
    lcc_fn=None,
    tcc_fn=None,
    ssrd_fn=None,
    fdir_fn=None,
    tp_fn=None,
    imerg_p90_fn=None,
    u_10m_fn=None,
    p90_temp_offset: float | None = 1.5,
) -> pl.DataFrame:
    """Genera un DataFrame sintético compatible con el esquema WN3."""
    rows = []
    for i in range(hours_count):
        dt_loc = start_local + timedelta(hours=i)
        end_utc = dt_loc + timedelta(hours=3)  # CLT = UTC-3 -> UTC = local + 3h
        h = dt_loc.hour
        t_c = float(temp_fn(dt_loc, i))
        td_c = float(dew_fn(dt_loc, i)) if dew_fn else (t_c - 15.0)
        w10 = float(wind_10m_fn(dt_loc, i)) if wind_10m_fn else 8.0
        g10 = float(gust_10m_fn(dt_loc, i)) if gust_10m_fn else (w10 * 1.4)
        g100 = float(gust_100m_fn(dt_loc, i)) if gust_100m_fn else (g10 * 1.3)
        lcc = float(lcc_fn(dt_loc, i)) if lcc_fn else 5.0
        tcc = float(tcc_fn(dt_loc, i)) if tcc_fn else lcc
        ssrd = float(ssrd_fn(dt_loc, i)) if ssrd_fn else (850.0 if 11 <= h <= 15 else (400.0 if 8 <= h <= 18 else 0.0))
        fdir = float(fdir_fn(dt_loc, i)) if fdir_fn else (ssrd * 0.8)
        tp = float(tp_fn(dt_loc, i)) if tp_fn else 0.0
        im90 = float(imerg_p90_fn(dt_loc, i)) if imerg_p90_fn else 0.0

        row = {
            "init_time": datetime(2026, 11, 26, 12, 0, tzinfo=timezone.utc),
            "end_time": end_utc,
            "lead_time_hours": i + 1,
            "lat": -33.45,
            "lon": -70.60,
            "temp_5km_p50_c": t_c,
            "dewpoint_2m_p50_c": td_c,
            "wind_10m_p50_kmh": w10,
            "wind_10m_p90_kmh": g10,
            "wind_100m_p90_kmh": g100,
            "pressure_p50_hpa": 1015.0,
            "lcc_p50_pct": lcc,
            "tcc_p50_pct": tcc,
            "ssrd_1h_p50_wm2": ssrd,
            "fdir_1h_p50_wm2": fdir,
            "tp_1h_mean_mm": tp,
            "imerg_1h_p90_mm": im90,
        }
        if p90_temp_offset is not None:
            row["temp_5km_p90_c"] = t_c + p90_temp_offset
        if u_10m_fn is not None:
            row["wind_u_10m_p50"] = float(u_10m_fn(dt_loc, i))
            row["wind_v_10m_p50"] = 0.0
            row["wind_dir_10m_deg"] = 90.0 if row["wind_u_10m_p50"] < 0 else 270.0
        rows.append(row)
    return pl.DataFrame(rows)


class TestSummerMetrics(unittest.TestCase):
    def test_heatwave_3_consecutive_days_and_isolated_peak(self):
        # Noviembre: umbral DMC = 31.5°C. Días 1,2,3 >= 31.5 (Ola), Día 4 = 29, Día 5 = 32 (Pico aislado)
        start = datetime(2026, 11, 20, 0, 0)
        daily_peaks = [32.0, 33.5, 34.0, 29.0, 32.2]

        def temp_fn(dt, idx):
            d_idx = idx // 24
            peak = daily_peaks[d_idx]
            return peak if dt.hour == 16 else 18.0 + (4.0 if 13 <= dt.hour <= 18 else 0.0)

        df = _make_hourly_df(start, 24 * 5, temp_fn=temp_fn)
        res = analyze_heatwaves_day(df)

        self.assertTrue(res["has_heatwave"])
        self.assertEqual(res["max_streak"], 3)
        days = res["days"]
        self.assertEqual(days[0]["heatwave_status"], "Dia 1/3 Ola de Calor")
        self.assertEqual(days[1]["heatwave_status"], "Dia 2/3 Ola de Calor")
        self.assertEqual(days[2]["heatwave_status"], "Dia 3/3 Ola de Calor")
        self.assertEqual(days[3]["heatwave_status"], "Normal")
        self.assertEqual(days[4]["heatwave_status"], "Pico aislado")
        self.assertEqual(days[0]["hora_peak_clt"], 16)
        self.assertEqual(days[0]["t_max_p90"], 33.5)

    def test_night_sleep_tropical_and_heatwave(self):
        # 2 noches consecutivas cálidas/tropicales -> Ola de Calor Nocturna
        start = datetime(2026, 12, 10, 18, 0)

        def temp_fn(dt, idx):
            if idx < 24:
                # Noche 1: bedtime 23h = 26°C, min = 20.5°C -> NOCHE TROPICAL
                if dt.hour == 23:
                    return 26.0
                if 0 <= dt.hour <= 7:
                    return 20.5
            else:
                # Noche 2: bedtime 23h = 23.5°C, min = 18.5°C -> CALIDO (>= 18°C)
                if dt.hour == 23:
                    return 23.5
                if 0 <= dt.hour <= 7:
                    return 18.5
            return 28.0

        df = _make_hourly_df(start, 48, temp_fn=temp_fn, wind_10m_fn=lambda dt, i: 3.0)
        res = analyze_night_sleep(df)

        self.assertTrue(res["has_night_heatwave"])
        self.assertEqual(len(res["nights"]), 2)
        self.assertEqual(res["nights"][0]["category"], "NOCHE TROPICAL")
        self.assertEqual(res["nights"][0]["wind_label"], "Calma")
        self.assertEqual(res["nights"][1]["category"], "CALIDO")
        self.assertTrue(res["nights"][0]["in_night_heatwave"])
        self.assertTrue(res["nights"][1]["in_night_heatwave"])

    def test_coastal_trough_persistent_vs_morning_clearing(self):
        start = datetime(2026, 11, 27, 0, 0)

        # Caso 1: Vaguada Matinal que quiebra a las 12:00
        df_clear = _make_hourly_df(
            start,
            24,
            temp_fn=lambda dt, i: 21.0 if dt.hour >= 12 else 16.0,
            lcc_fn=lambda dt, i: 75.0 if dt.hour < 12 else 15.0,
            fdir_fn=lambda dt, i: 120.0 if dt.hour < 12 else 650.0,
        )
        res_clear = detect_coastal_trough(df_clear)
        self.assertEqual(res_clear["status"], "VAGUADA MATINAL (QUIEBRA)")
        self.assertEqual(res_clear["clearing_hour"], 12)

        # Caso 2: Vaguada Persistente todo el día
        df_pers = _make_hourly_df(
            start,
            24,
            temp_fn=lambda dt, i: 16.5,
            lcc_fn=lambda dt, i: 80.0,
            fdir_fn=lambda dt, i: 150.0,
        )
        res_pers = detect_coastal_trough(df_pers)
        self.assertEqual(res_pers["status"], "VAGUADA PERSISTENTE")
        self.assertIsNone(res_pers["clearing_hour"])

    def test_renaca_beach_index_and_afternoon_surada(self):
        start = datetime(2026, 11, 28, 0, 0)

        # Mañana/mediodía ideal (10-14h: 24°C, viento 8 km/h, despejado) + Surada desde 15:00 (22 km/h, ráf 32 km/h)
        df = _make_hourly_df(
            start,
            24,
            temp_fn=lambda dt, i: 24.0 if 10 <= dt.hour <= 15 else 19.5,
            wind_10m_fn=lambda dt, i: 8.0 if dt.hour < 15 else 22.0,
            gust_10m_fn=lambda dt, i: 14.0 if dt.hour < 15 else 32.0,
            lcc_fn=lambda dt, i: 5.0,
            fdir_fn=lambda dt, i: 750.0,
        )
        res = analyze_renaca_beach(df)
        self.assertEqual(res["surada_from_hour"], 15)
        self.assertIsNotNone(res["best_window"])
        self.assertEqual(res["best_window"]["start_hour"], 10)
        self.assertGreaterEqual(res["best_window"]["avg_score"], 9.5)

        # Chequeo puntual de penalizaciones extremas
        bad = score_renaca_hour(
            temp_c=16.0, wind_10m_kmh=26.0, gust_10m_kmh=40.0,
            lcc_pct=85.0, tcc_pct=90.0, fdir_wm2=100.0, tp_mm=2.0, imerg_p90_mm=2.5,
        )
        self.assertEqual(bad["score"], 1.0)
        self.assertEqual(bad["label"], "NO APTO PLAYA")

    def test_fire_risk_30_30_30_boton_rojo_and_puelche(self):
        start = datetime(2026, 11, 29, 0, 0)
        # 3 horas con T=35°C, Td=3°C (HR~14% <=30%), Viento 25 km/h / Ráf 38 km/h, HR nocturna <45%, Puelche u=-4 m/s
        df = _make_hourly_df(
            start,
            24,
            temp_fn=lambda dt, i: 35.0 if 14 <= dt.hour <= 16 else 24.0,
            dew_fn=lambda dt, i: 3.0,
            wind_10m_fn=lambda dt, i: 25.0 if 14 <= dt.hour <= 16 else 10.0,
            gust_10m_fn=lambda dt, i: 38.0 if 14 <= dt.hour <= 16 else 15.0,
            gust_100m_fn=lambda dt, i: 52.0 if 14 <= dt.hour <= 16 else 20.0,
            u_10m_fn=lambda dt, i: -4.5 if 14 <= dt.hour <= 16 else -0.5,
        )
        res = analyze_fire_risk(df)
        self.assertEqual(res["hours_30_30_30"], 3)
        self.assertTrue(res["no_night_recovery"])
        self.assertTrue(res["puelche_detected"])
        self.assertGreaterEqual(res["vpd_max_kpa"], 4.0)
        self.assertEqual(res["level"], "BOTON ROJO")

        # Verificar fórmulas base HR y VPD
        self.assertLess(calc_relative_humidity(35.0, 3.0), 20.0)
        self.assertGreater(calc_vpd_kpa(35.0, 3.0), 4.0)

    def test_uv_proxy_and_sport_windows(self):
        start = datetime(2026, 11, 30, 0, 0)

        def temp_fn(dt, idx):
            h = dt.hour
            if 6 <= h <= 9:
                return 19.0
            if 10 <= h <= 18:
                return 31.0
            if h == 19:
                return 26.0
            return 23.0  # 20..22 <= 25°C

        def ssrd_fn(dt, idx):
            h = dt.hour
            if 11 <= h <= 16:
                return 935.0  # UV ~11 >= 8
            if 6 <= h <= 9:
                return 250.0  # UV ~3 < 6
            if h >= 20:
                return 50.0   # UV ~1 <= 3
            return 500.0

        df = _make_hourly_df(start, 24, temp_fn=temp_fn, ssrd_fn=ssrd_fn)
        uv_res = analyze_uv_proxy(df)
        sport_res = analyze_sport_windows(df)

        self.assertEqual(calc_uv_approx(935.0), 11)
        self.assertEqual(uv_res["uv_peak"], 11)
        self.assertEqual(uv_res["extreme_window"], "11:00-16:00")
        self.assertEqual(sport_res["morning_window"], "06:00-09:00")
        self.assertEqual(sport_res["evening_window"], "desde 20:00")

    def test_coastal_sky_classification_tcc_vs_lcc(self):
        start = datetime(2026, 12, 6, 0, 0)

        # 1. NUBOSO ALTO: LCC ~2%, TCC 100%, FDIR 275 W/m²
        df_high_overcast = _make_hourly_df(
            start,
            24,
            temp_fn=lambda dt, i: 19.0,
            lcc_fn=lambda dt, i: 2.0,
            tcc_fn=lambda dt, i: 100.0,
            fdir_fn=lambda dt, i: 275.0,
        )
        res_high = detect_coastal_trough(df_high_overcast)
        self.assertEqual(res_high["status"], "NUBOSO ALTO")
        self.assertEqual(res_high["short_tag"], "NubAlto")
        self.assertIsNone(res_high["clearing_hour"])
        self.assertEqual(res_high["tcc_pm_pct"], 100.0)

        # 2. SOL VELADO: LCC ~5%, TCC 90%, FDIR 660 W/m² + pen_cloud == 0.4
        df_veiled = _make_hourly_df(
            start,
            24,
            temp_fn=lambda dt, i: 23.0,
            lcc_fn=lambda dt, i: 5.0,
            tcc_fn=lambda dt, i: 90.0,
            fdir_fn=lambda dt, i: 660.0,
        )
        res_veiled = detect_coastal_trough(df_veiled)
        self.assertEqual(res_veiled["status"], "SOL VELADO")
        self.assertEqual(res_veiled["short_tag"], "SolVelado")
        self.assertIsNone(res_veiled["clearing_hour"])
        hr_veiled = score_renaca_hour(
            temp_c=23.0, wind_10m_kmh=10.0, gust_10m_kmh=15.0,
            lcc_pct=5.0, tcc_pct=90.0, fdir_wm2=660.0,
        )
        self.assertEqual(hr_veiled["penalties"]["cloud"], 0.4)

        # 3. DESPEJADO: LCC 5%, TCC 15%, FDIR 750 W/m²
        df_clear = _make_hourly_df(
            start,
            24,
            temp_fn=lambda dt, i: 24.0,
            lcc_fn=lambda dt, i: 5.0,
            tcc_fn=lambda dt, i: 15.0,
            fdir_fn=lambda dt, i: 750.0,
        )
        res_clear = detect_coastal_trough(df_clear)
        self.assertEqual(res_clear["status"], "DESPEJADO")
        self.assertEqual(res_clear["short_tag"], "Despejado")
        self.assertIsNone(res_clear["clearing_hour"])

        # Compatibilidad retroactiva si faltara columna tcc_p50_pct
        df_no_tcc = df_clear.drop("tcc_p50_pct")
        res_no_tcc = detect_coastal_trough(df_no_tcc)
        self.assertEqual(res_no_tcc["status"], "DESPEJADO")
        self.assertEqual(res_no_tcc["tcc_pm_pct"], 5.0)

    def test_renaca_beach_precipitation_units_and_drizzle_guardrail(self):
        start = datetime(2026, 12, 5, 0, 0)

        # 4. Garúa matinal leve (0.08 mm/h x 5h = 0.40 mm, imerg_p90 = 0.0) -> rain == 0.0
        df_light_drizzle = _make_hourly_df(
            start,
            24,
            temp_fn=lambda dt, i: 22.0,
            lcc_fn=lambda dt, i: 10.0,
            fdir_fn=lambda dt, i: 700.0,
            tp_fn=lambda dt, i: 0.08 if 10 <= dt.hour <= 14 else 0.0,
            imerg_p90_fn=lambda dt, i: 0.0,
        )
        res_light = analyze_renaca_beach(df_light_drizzle)
        self.assertEqual(res_light["penalties"]["rain"], 0.0)

        # 5. Llovizna persistente prolongada (0.18 mm/h x 9h = 1.62 mm, imerg_p90 = 0.0) -> rain == 1.5
        df_prolonged_drizzle = _make_hourly_df(
            start,
            24,
            temp_fn=lambda dt, i: 22.0,
            lcc_fn=lambda dt, i: 10.0,
            fdir_fn=lambda dt, i: 700.0,
            tp_fn=lambda dt, i: 0.18 if 10 <= dt.hour <= 18 else 0.0,
            imerg_p90_fn=lambda dt, i: 0.0,
        )
        res_prolonged = analyze_renaca_beach(df_prolonged_drizzle)
        self.assertEqual(res_prolonged["penalties"]["rain"], 1.5)
        self.assertEqual(res_prolonged["score"], 8.5)

        # 6. Lluvia horaria real (peak tp = 0.5 mm/h en una hora) -> rain == 3.0
        df_real_rain = _make_hourly_df(
            start,
            24,
            temp_fn=lambda dt, i: 22.0,
            lcc_fn=lambda dt, i: 10.0,
            fdir_fn=lambda dt, i: 700.0,
            tp_fn=lambda dt, i: 0.5 if dt.hour == 13 else 0.0,
            imerg_p90_fn=lambda dt, i: 0.0,
        )
        res_real = analyze_renaca_beach(df_real_rain)
        self.assertEqual(res_real["penalties"]["rain"], 3.0)


if __name__ == "__main__":
    unittest.main()
