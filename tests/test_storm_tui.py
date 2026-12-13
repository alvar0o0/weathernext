"""Tests para el analizador sinóptico Omarchy Cyber HUD (storm_tui.py y tui_common.py)."""

from datetime import datetime, timezone
import io
import unittest
from unittest.mock import patch

import polars as pl
from rich.console import Console

import storm_tui
import tui_common
from tests.test_summer_metrics import _make_hourly_df


class TestStormTUI(unittest.TestCase):
    def setUp(self):
        base_df = _make_hourly_df(
            datetime(2026, 11, 28, 0, 0),
            48,
            temp_fn=lambda dt, i: 12.0 + (10.0 if 13 <= dt.hour <= 17 else 3.0),
            tp_fn=lambda dt, i: 1.5 if 6 <= i <= 10 else 0.0,
            imerg_p90_fn=lambda dt, i: 3.2 if 6 <= i <= 10 else 0.0,
        ).with_columns([
            pl.lit(-33.50).alias("lat_10km"),
            pl.lit(-70.60).alias("lon_10km"),
            pl.col("tp_1h_mean_mm").alias("tp_1h_p75_mm"),
            (pl.col("imerg_1h_p90_mm") * 0.5).alias("imerg_1h_p50_mm"),
            (pl.col("imerg_1h_p90_mm") * 0.5).alias("imerg_1h_mean_mm"),
            pl.lit(1015.0).alias("pressure_p50_hpa"),
        ])
        ren_df = base_df.with_columns([
            pl.lit(-32.95).alias("lat"),
            pl.lit(-71.55).alias("lon"),
            pl.lit(-33.00).alias("lat_10km"),
            pl.lit(-71.60).alias("lon_10km"),
        ])
        self.raw_df = pl.concat([base_df, ren_df])

    def test_storm_mobile_renders_within_50_cols_and_hud_panels(self):
        buf = io.StringIO()
        test_console = Console(file=buf, width=48, force_terminal=False, color_system=None)
        storm_tui.render_storm_view(
            self.raw_df,
            "2026-11-28 00:00 UTC",
            preset_key="casa",
            is_mobile=True,
            out_console=test_console,
        )
        out = buf.getvalue()
        self.assertIn("SINOPTICO", out)
        self.assertIn("01 // SINTESIS MESOESCALA", out)
        self.assertIn("02 // RESUMEN DIARIO", out)
        self.assertIn("03 // GRADIENTE CUENCA", out)
        self.assertIn("04 // CRONOGRAMA 36H • 1H", out)
        self.assertLess(max(len(line) for line in out.splitlines()), 50)

    def test_storm_desktop_renders_all_five_panels(self):
        buf = io.StringIO()
        test_console = Console(file=buf, width=110, force_terminal=False, color_system=None)
        storm_tui.render_storm_view(
            self.raw_df,
            "2026-11-28 00:00 UTC",
            preset_key="renaca",
            is_mobile=False,
            hours=24,
            out_console=test_console,
        )
        out = buf.getvalue()
        self.assertIn("OMARCHY CYBER HUD", out)
        self.assertIn("01 // ACUMULADO", out)
        self.assertIn("02 // MESOESCALA & PICO 1H", out)
        self.assertIn("03 // RESUMEN DIARIO", out)
        self.assertIn("04 // GRADIENTE TOPOGRAFICO", out)
        self.assertIn("05 // CRONOGRAMA MESOESCALA • 24H • PASOS 1H", out)

    def test_preset_aliases_and_console_viewport_standard(self):
        self.assertEqual(tui_common.resolve_preset_key("nunoa"), "casa")
        self.assertEqual(tui_common.resolve_preset_key("las-condes"), "trabajo")
        self.assertEqual(tui_common.resolve_preset_key("pie-andino"), "pie_andino")
        self.assertEqual(tui_common.resolve_preset_key("desconocido"), "casa")

        mob_c, is_mob = tui_common.create_console(is_mobile=True)
        self.assertTrue(is_mob)
        self.assertEqual(mob_c.width, 48)

        desk_c, is_mob_d = tui_common.create_console(is_desktop=True)
        self.assertFalse(is_mob_d)
        self.assertGreaterEqual(desk_c.width, 108)

    def test_passed_peak_shows_upcoming_peak_and_remaining_rain(self):
        # Dataset starts 2026-11-28 00:00 UTC -> local 2026-11-27 21:00 CLT.
        # Peak in fixture is at i=6..10 (2026-11-28 03:00..07:00 CLT).
        # Simulate current time at 2026-11-28 12:00 CLT (after global peak) with a secondary rain pulse ahead.
        df_two_peaks = _make_hourly_df(
            datetime(2026, 11, 28, 0, 0),
            48,
            temp_fn=lambda dt, i: 15.0,
            tp_fn=lambda dt, i: 4.5 if i == 8 else (2.1 if i == 20 else 0.0),
            imerg_p90_fn=lambda dt, i: 5.0 if i == 8 else (0.0 if i != 20 else 1.8),
        ).with_columns([
            pl.lit(-33.50).alias("lat_10km"),
            pl.lit(-70.60).alias("lon_10km"),
            pl.col("tp_1h_mean_mm").alias("tp_1h_p75_mm"),
            (pl.col("imerg_1h_p90_mm") * 0.5).alias("imerg_1h_p50_mm"),
            (pl.col("imerg_1h_p90_mm") * 0.5).alias("imerg_1h_mean_mm"),
            pl.lit(1015.0).alias("pressure_p50_hpa"),
        ])
        fake_now = datetime(2026, 11, 28, 12, 0, tzinfo=timezone(tui_common.SANTIAGO_TZ_OFFSET))

        buf = io.StringIO()
        test_console = Console(file=buf, width=48, force_terminal=False, color_system=None)
        with patch.object(storm_tui, "get_current_clt_time", return_value=fake_now):
            storm_tui.render_storm_view(
                df_two_peaks,
                "2026-11-28 00:00 UTC",
                preset_key="casa",
                is_mobile=True,
                out_console=test_console,
            )
        out = buf.getvalue()
        self.assertIn("RESTA", out)
        self.assertIn("PROX PICO", out)
        self.assertIn("2.1mm/h", out)
        self.assertIn("PICO RUN", out)
        self.assertIn("(paso)", out)
        self.assertLess(max(len(line) for line in out.splitlines()), 50)


if __name__ == "__main__":
    unittest.main()
