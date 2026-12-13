"""Tests para la UI cyber Omarchy y matriz 24h en weather_app.py."""

from datetime import datetime
import io
import unittest
from unittest.mock import patch

from rich.console import Console

import weather_app
from tests.test_summer_metrics import _make_hourly_df


class TestWeatherAppTUI(unittest.TestCase):
    def setUp(self):
        self.df_casa = _make_hourly_df(
            datetime(2026, 11, 28, 0, 0),
            48,
            temp_fn=lambda dt, i: 16.0 + (14.0 if 13 <= dt.hour <= 17 else 4.0 * (dt.hour / 24.0)),
        )
        self.df_ren = self.df_casa.with_columns([
            weather_app.pl.lit(-32.95).alias("lat"),
            weather_app.pl.lit(-71.55).alias("lon"),
        ])
        self.raw_df = weather_app.ensure_local_columns(
            weather_app.pl.concat([self.df_casa, self.df_ren])
        )

    def test_omarchy_palette_has_required_keys(self):
        pal = weather_app.load_omarchy_palette()
        for k in ("theme_name", "bg", "fg", "muted", "cyan", "blue", "magenta", "red", "yellow", "green"):
            self.assertIn(k, pal)
            self.assertTrue(pal[k])

    def test_urban_and_coast_render_all_24_hours_within_50_cols_mobile(self):
        buf = io.StringIO()
        test_console = Console(file=buf, width=48, force_terminal=False, color_system=None)
        with patch.object(weather_app, "console", test_console):
            weather_app.render_urban_view(self.raw_df, "2026-11-28 00:00 UTC", "casa", is_mobile=True, target_date_str="2026-11-28")
        out_urban = buf.getvalue()
        for h in range(24):
            self.assertIn(f"{h:02d}h", out_urban)
        self.assertLess(max(len(line) for line in out_urban.splitlines()), 50)

        buf_coast = io.StringIO()
        coast_console = Console(file=buf_coast, width=48, force_terminal=False, color_system=None)
        with patch.object(weather_app, "console", coast_console):
            weather_app.render_coast_view(self.raw_df, "2026-11-28 00:00 UTC", "renaca", is_mobile=True, target_date_str="2026-11-28")
        out_coast = buf_coast.getvalue()
        self.assertIn("INDICE PLAYA HUMBOLDT", out_coast)
        for h in range(24):
            self.assertIn(f"{h:02d}h", out_coast)
        self.assertLess(max(len(line) for line in out_coast.splitlines()), 50)

    def test_current_clt_time_and_hour(self):
        now_clt = weather_app.get_current_clt_time()
        self.assertIsNotNone(now_clt.tzinfo)
        self.assertEqual(now_clt.utcoffset(), weather_app.SANTIAGO_TZ_OFFSET)

        cur_h = weather_app._current_clt_hour(now_clt.date())
        self.assertEqual(cur_h, now_clt.hour)

        other_date = now_clt.date().replace(year=now_clt.date().year - 1)
        self.assertIsNone(weather_app._current_clt_hour(other_date))

    def test_build_hourly_matrix_rows_fixed_date_includes_24h(self):
        target_d = weather_app.date(2026, 11, 28)
        rows, tm, td = weather_app.build_hourly_matrix_rows(self.df_casa, target_d, "2026-11-28")
        self.assertEqual(len(rows), 25)
        self.assertEqual(rows[0]["label_mobile"].strip(), "00h")
        self.assertEqual(rows[-1]["label_mobile"].strip(), "24h")
        self.assertEqual(rows[-1]["label_desktop"].strip(), "24:00")
        self.assertIn("24H", tm)
        self.assertIn("24H", td)

    def test_build_hourly_matrix_rows_rolling_24_hours(self):
        target_d = weather_app.date(2026, 11, 28)
        rows, tm, td = weather_app.build_hourly_matrix_rows(self.df_casa, target_d, None)
        self.assertEqual(len(rows), 24)
        self.assertIn("PROXIMAS 24H", tm)
        self.assertIn("PRÓXIMAS 24 HORAS", td)

    def test_trough_color_and_escape_verdict_for_new_statuses(self):
        self.assertEqual(weather_app._trough_color("SOL VELADO"), weather_app.PAL["cyan"])
        self.assertEqual(weather_app._trough_color("NUBOSO ALTO"), weather_app.PAL["yellow"])

        verdict, col = weather_app._compute_escape_verdict(
            stgo_tmax=31.0,
            stgo_night_min=16.0,
            in_hw=False,
            beach={"score": 5.8, "penalties": {"cloud": 1.5, "wind": 0.8}, "surada_from_hour": None},
            trough={"status": "NUBOSO ALTO"},
        )
        self.assertEqual(verdict, "NUBLADO")
        self.assertEqual(col, weather_app.PAL["yellow"])

    def test_coast_view_veiled_sun_omits_sin_quiebre_and_shows_tcc_mobile(self):
        df_veiled = _make_hourly_df(
            datetime(2026, 12, 6, 0, 0),
            24,
            temp_fn=lambda dt, i: 22.0,
            lcc_fn=lambda dt, i: 4.0,
            tcc_fn=lambda dt, i: 90.0,
            fdir_fn=lambda dt, i: 660.0,
        ).with_columns([
            weather_app.pl.lit(-32.95).alias("lat"),
            weather_app.pl.lit(-71.55).alias("lon"),
        ])
        raw_veiled = weather_app.ensure_local_columns(df_veiled)

        buf = io.StringIO()
        test_console = Console(file=buf, width=48, force_terminal=False, color_system=None)
        with patch.object(weather_app, "console", test_console):
            weather_app.render_coast_view(raw_veiled, "2026-12-06 00:00 UTC", "renaca", is_mobile=True, target_date_str="2026-12-06")
        out = buf.getvalue()
        self.assertIn("SOL VELADO", out)
        self.assertIn("TCC 90%", out)
        self.assertNotIn("Sin quiebre claro", out)
        self.assertLess(max(len(line) for line in out.splitlines()), 50)


if __name__ == "__main__":
    unittest.main()
