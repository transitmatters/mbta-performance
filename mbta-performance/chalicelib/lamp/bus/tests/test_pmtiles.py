import json
from math import nan
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import pandas as pd

from .. import pmtiles


def _segments(
    day_type: str | None = None,
    time_bands: tuple[str, ...] = ("am_peak",),
    shared_routes: str | None = None,
    n_traversals: int = 12,
    terminal_section: str | None = None,
) -> pd.DataFrame:
    return pd.concat(
        [_segment(time_band, day_type, shared_routes, n_traversals, terminal_section) for time_band in time_bands],
        ignore_index=True,
    )


def _segment(
    time_band: str, day_type: str | None, shared_routes: str | None, n_traversals: int, terminal_section: str | None
) -> pd.DataFrame:
    row = {
        "route_id": "1",
        "direction_id": 0,
        "from_stop_id": "s1",
        "to_stop_id": "s2",
        "from_stop_name": "A",
        "to_stop_name": "B",
        "time_band": time_band,
        "n_traversals": n_traversals,
        "n_interpolated": 1,
        "segment_length_m": 500.4,
        "running_length_m": 410.4,
        "p50_running_time_seconds": 79.74,
        "p50_running_speed_mph": 11.5123,
        "p10_running_speed_mph": 14.26,
        "p90_running_speed_mph": 8.04,
        "free_flow_running_time_seconds": 61.6,
        # In the GeoParquet, but not the tiles: the map works delay out from the two times.
        "free_flow_traversals": 14,
        "p50_delay_seconds": 18.14,
        # Arrival to arrival: the speed reaches the tiles, its time and the dwell don't.
        "p50_total_time_seconds": 97.26,
        "p50_speed_mph": 10.2348,
        "median_dwell_seconds": 23.4,
        "terminal_section": terminal_section,
        "coordinates": [(-71.05, 42.36), (-71.06, 42.37)],
        # Null off a shared stop pair (see shared_segments.py), as on most rows.
        "shared_routes": shared_routes,
    }
    # day_type is only present on the weekly/monthly trend rollups (trends.py), never on a
    # daily frame -- most tests exercise the daily shape, so it's opt-in here.
    if day_type is not None:
        row["day_type"] = day_type
    return pd.DataFrame([row])


class TestSplitAllDay(unittest.TestCase):
    def test_separates_all_day_rows_from_band_rows(self):
        frame = _segments(time_bands=("am_peak", "all_day", "midday"))

        bands, all_day = pmtiles.split_all_day(frame)

        self.assertEqual(list(bands.time_band), ["am_peak", "midday"])
        self.assertEqual(list(all_day.time_band), ["all_day"])
        # Nothing else changes: the all_day archive carries the same columns as the bands'.
        self.assertEqual(list(bands.columns), list(all_day.columns))


class TestRequireTippecanoe(unittest.TestCase):
    def test_raises_a_clear_error_when_not_on_path(self):
        with mock.patch.object(pmtiles.shutil, "which", return_value=None):
            with self.assertRaisesRegex(RuntimeError, "not on PATH"):
                pmtiles.build_pmtiles_bytes(_segments())


class TestBuildPmtilesBytes(unittest.TestCase):
    """Exercises the column-filtering and command construction without needing the real
    tippecanoe binary, so this passes even where it isn't installed."""

    def _fake_run(self, command: list[str], **_kwargs) -> subprocess.CompletedProcess:
        geojson_path = Path(command[-1])
        output_path = Path(command[command.index("--output") + 1])
        with geojson_path.open() as f:
            # GeoJSONSeq (RFC 8142) prefixes each record with an ASCII record separator.
            self.written_properties = [
                json.loads(line.lstrip("\x1e"))["properties"] for line in f if line.strip("\x1e\n")
            ]
        output_path.write_bytes(b"PMTiles\x03fake")
        return subprocess.CompletedProcess(command, 0)

    def test_only_tile_properties_reach_tippecanoe(self):
        with (
            mock.patch.object(pmtiles.shutil, "which", return_value="/usr/bin/tippecanoe"),
            mock.patch.object(pmtiles.subprocess, "run", side_effect=self._fake_run),
        ):
            data = pmtiles.build_pmtiles_bytes(_segments())

        self.assertEqual(data, b"PMTiles\x03fake")
        self.assertEqual(len(self.written_properties), 1)
        # day_type isn't in a daily-shaped frame -- absent columns are dropped, not required.
        self.assertEqual(set(self.written_properties[0]), set(pmtiles.TILE_PROPERTIES) - {"day_type"})

    def test_day_type_reaches_tippecanoe_when_present(self):
        # Present on the weekly/monthly trend rollups (trends.py) -- confirms it isn't
        # silently dropped like the columns TILE_PROPERTIES deliberately excludes.
        with (
            mock.patch.object(pmtiles.shutil, "which", return_value="/usr/bin/tippecanoe"),
            mock.patch.object(pmtiles.subprocess, "run", side_effect=self._fake_run),
        ):
            pmtiles.build_pmtiles_bytes(_segments(day_type="business_day"))

        self.assertEqual(self.written_properties[0]["day_type"], "business_day")

    def test_rounds_speed_length_and_time_to_what_the_dashboard_shows(self):
        with (
            mock.patch.object(pmtiles.shutil, "which", return_value="/usr/bin/tippecanoe"),
            mock.patch.object(pmtiles.subprocess, "run", side_effect=self._fake_run),
        ):
            pmtiles.build_pmtiles_bytes(_segments())

        properties = self.written_properties[0]
        self.assertEqual(properties["p50_running_speed_mph"], 11.5)
        self.assertEqual(properties["p50_speed_mph"], 10.2)
        # Written as JSON integers, not 500.0, so tippecanoe stores them as integers too.
        self.assertIs(type(properties["segment_length_m"]), int)
        self.assertEqual(properties["segment_length_m"], 500)
        self.assertEqual(properties["running_length_m"], 410)
        self.assertIs(type(properties["p50_running_time_seconds"]), int)
        self.assertEqual(properties["p50_running_time_seconds"], 80)
        self.assertIs(type(properties["free_flow_running_time_seconds"]), int)
        self.assertEqual(properties["free_flow_running_time_seconds"], 62)
        # To two significant figures, either side of 10 mph.
        self.assertEqual(properties["p10_running_speed_mph"], 14.0)
        self.assertEqual(properties["p90_running_speed_mph"], 8.0)

    def test_a_row_with_too_few_trips_gets_no_speed_range(self):
        with (
            mock.patch.object(pmtiles.shutil, "which", return_value="/usr/bin/tippecanoe"),
            mock.patch.object(pmtiles.subprocess, "run", side_effect=self._fake_run),
        ):
            pmtiles.build_pmtiles_bytes(_segments(n_traversals=pmtiles.SPEED_RANGE_MINIMUM_TRAVERSALS - 1))

        properties = self.written_properties[0]
        self.assertIsNone(properties.get("p10_running_speed_mph"))
        self.assertIsNone(properties.get("p90_running_speed_mph"))

    def test_a_segment_too_short_for_a_running_speed_gets_none(self):
        short = _segments().assign(
            running_length_m=nan, p50_running_speed_mph=nan, p10_running_speed_mph=nan, p90_running_speed_mph=nan
        )
        with (
            mock.patch.object(pmtiles.shutil, "which", return_value="/usr/bin/tippecanoe"),
            mock.patch.object(pmtiles.subprocess, "run", side_effect=self._fake_run),
        ):
            pmtiles.build_pmtiles_bytes(short)

        properties = self.written_properties[0]
        for column in ("running_length_m", "p50_running_speed_mph", "p10_running_speed_mph", "p90_running_speed_mph"):
            self.assertIsNone(properties.get(column))
        self.assertEqual(properties["segment_length_m"], 500)

    def test_a_nan_is_left_null_rather_than_failing_the_upload(self):
        # p50_running_time_seconds is NaN on a row where no traversal had a usable running time.
        frame = _segments().assign(p50_running_time_seconds=nan, p50_running_speed_mph=nan)
        with (
            mock.patch.object(pmtiles.shutil, "which", return_value="/usr/bin/tippecanoe"),
            mock.patch.object(pmtiles.subprocess, "run", side_effect=self._fake_run),
        ):
            pmtiles.build_pmtiles_bytes(frame)

        properties = self.written_properties[0]
        self.assertIsNone(properties.get("p50_running_time_seconds"))
        self.assertEqual(properties["segment_length_m"], 500)
        self.assertEqual(properties["running_length_m"], 410)

    def test_a_segment_with_no_free_flow_gets_none(self):
        frame = _segments().assign(free_flow_running_time_seconds=nan, free_flow_traversals=None, p50_delay_seconds=nan)
        with (
            mock.patch.object(pmtiles.shutil, "which", return_value="/usr/bin/tippecanoe"),
            mock.patch.object(pmtiles.subprocess, "run", side_effect=self._fake_run),
        ):
            pmtiles.build_pmtiles_bytes(frame)

        properties = self.written_properties[0]
        self.assertIsNone(properties.get("free_flow_running_time_seconds"))
        self.assertEqual(properties["p50_running_time_seconds"], 80)

    def test_only_the_arrival_to_arrival_speed_reaches_the_segment_tiles(self):
        # Time at the stop is on the dwell layer, and the map works the arrival-to-arrival time
        # back out of its speed.
        self.assertFalse([column for column in pmtiles.TILE_PROPERTIES if "dwell" in column or "total" in column])
        self.assertIn("p50_speed_mph", pmtiles.TILE_PROPERTIES)
        self.assertNotIn("p10_speed_mph", pmtiles.TILE_PROPERTIES)
        self.assertNotIn("p90_speed_mph", pmtiles.TILE_PROPERTIES)

    def test_all_day_rows_reach_tippecanoe_with_the_same_properties_as_a_band(self):
        # The map filters on an exact time_band match, so all_day must arrive as a plain
        # time_band value carrying every property a band feature has.
        with (
            mock.patch.object(pmtiles.shutil, "which", return_value="/usr/bin/tippecanoe"),
            mock.patch.object(pmtiles.subprocess, "run", side_effect=self._fake_run),
        ):
            pmtiles.build_pmtiles_bytes(_segments(time_bands=("am_peak", "all_day")))

        by_band = {properties["time_band"]: properties for properties in self.written_properties}
        self.assertEqual(set(by_band), {"am_peak", "all_day"})
        self.assertEqual(set(by_band["all_day"]), set(by_band["am_peak"]))

    def test_uses_the_segments_layer_and_configured_zoom_range(self):
        with (
            mock.patch.object(pmtiles.shutil, "which", return_value="/usr/bin/tippecanoe"),
            mock.patch.object(pmtiles.subprocess, "run", side_effect=self._fake_run) as run,
        ):
            pmtiles.build_pmtiles_bytes(_segments())

        command = run.call_args[0][0]
        self.assertIn("--layer", command)
        self.assertEqual(command[command.index("--layer") + 1], pmtiles.LAYER_NAME)
        self.assertEqual(command[command.index("--minimum-zoom") + 1], str(pmtiles.MINIMUM_ZOOM))
        self.assertEqual(command[command.index("--maximum-zoom") + 1], str(pmtiles.MAXIMUM_ZOOM))
        # Without these, a dense real day (many overlapping time-band/direction duplicates at
        # high zoom) fails outright instead of tiling -- see _run_tippecanoe's comment.
        self.assertIn("--drop-densest-as-needed", command)
        self.assertIn("--extend-zooms-if-still-dropping", command)
        self.assertEqual(command[command.index("--maximum-tile-bytes") + 1], str(pmtiles.MAXIMUM_TILE_BYTES))

    def test_raises_on_a_nonzero_exit(self):
        def failing_run(command, **_kwargs):
            return subprocess.CompletedProcess(command, 1, stderr="boom")

        with (
            mock.patch.object(pmtiles.shutil, "which", return_value="/usr/bin/tippecanoe"),
            mock.patch.object(pmtiles.subprocess, "run", side_effect=failing_run),
        ):
            with self.assertRaisesRegex(RuntimeError, "boom"):
                pmtiles.build_pmtiles_bytes(_segments())


def _dwells(time_bands: tuple[str, ...] = ("am_peak",)) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "route_id": "1",
                "direction_id": 0,
                "stop_id": "s1",
                "stop_name": "A",
                "time_band": time_band,
                "n_dwells": 12,
                "median_dwell_seconds": 23.4,
                "p90_dwell_seconds": 61.0,
                "service_date": "2026-11-04",
                "coordinates": (-71.05, 42.36),
            }
            for time_band in time_bands
        ]
    )


class TestBuildDwellPmtilesBytes(TestBuildPmtilesBytes.__base__):
    _fake_run = TestBuildPmtilesBytes._fake_run

    def _build(self, frame):
        with (
            mock.patch.object(pmtiles.shutil, "which", return_value="/usr/bin/tippecanoe"),
            mock.patch.object(pmtiles.subprocess, "run", side_effect=self._fake_run) as run,
        ):
            pmtiles.build_dwell_pmtiles_bytes(frame)
        return run.call_args[0][0]

    def test_only_dwell_tile_properties_reach_tippecanoe_rounded(self):
        self._build(_dwells())

        properties = self.written_properties[0]
        self.assertEqual(set(properties), set(pmtiles.DWELL_TILE_PROPERTIES) - {"day_type"})
        # To the nearest DWELL_ROUNDING_SECONDS, as integers.
        self.assertIs(type(properties["median_dwell_seconds"]), int)
        self.assertEqual(properties["median_dwell_seconds"], 25)
        self.assertEqual(properties["p90_dwell_seconds"], 60)

    def test_uses_the_dwells_layer_and_its_zoom_range(self):
        command = self._build(_dwells())

        self.assertEqual(command[command.index("--layer") + 1], pmtiles.DWELL_LAYER_NAME)
        self.assertEqual(command[command.index("--minimum-zoom") + 1], str(pmtiles.DWELL_MINIMUM_ZOOM))
        self.assertEqual(command[command.index("--maximum-zoom") + 1], str(pmtiles.DWELL_MAXIMUM_ZOOM))
        # Every stop at every zoom it's shown at, rather than tippecanoe's default point thinning.
        self.assertEqual(command[command.index("--drop-rate") + 1], "1")


@unittest.skipUnless(shutil.which("tippecanoe"), "tippecanoe is not installed")
class TestBuildPmtilesBytesWithRealTippecanoe(unittest.TestCase):
    """Runs the actual binary when available -- gated so CI environments without it (or a
    developer's machine without it) still pass the rest of the suite."""

    def test_produces_a_segments_layer_with_only_tile_properties(self):
        data = pmtiles.build_pmtiles_bytes(
            _segments(
                day_type="business_day",
                time_bands=("am_peak", "all_day"),
                shared_routes="1,2",
                terminal_section="first",
            )
        )

        self.assertTrue(data.startswith(b"PMTiles"))

        # tippecanoe-decode needs to seek within a real .pmtiles file -- a pipe won't do.
        with tempfile.TemporaryDirectory() as tmp_dir:
            tileset_path = Path(tmp_dir) / "segments.pmtiles"
            tileset_path.write_bytes(data)
            decoded = subprocess.run(
                ["tippecanoe-decode", str(tileset_path)], capture_output=True, check=True, text=True
            ).stdout

        tile_json = json.loads(json.loads(decoded)["properties"]["json"])
        layer = tile_json["vector_layers"][0]

        self.assertEqual(layer["id"], pmtiles.LAYER_NAME)
        self.assertEqual(set(layer["fields"]), set(pmtiles.TILE_PROPERTIES))
        self.assertEqual(self._time_bands(decoded), {"am_peak", "all_day"})

    def test_split_archives_each_hold_only_their_own_rows(self):
        decoded = []
        for rows in pmtiles.split_all_day(_segments(time_bands=("am_peak", "midday", "all_day"))):
            with tempfile.TemporaryDirectory() as tmp_dir:
                tileset_path = Path(tmp_dir) / "segments.pmtiles"
                tileset_path.write_bytes(pmtiles.build_pmtiles_bytes(rows))
                decoded.append(
                    subprocess.run(
                        ["tippecanoe-decode", str(tileset_path)], capture_output=True, check=True, text=True
                    ).stdout
                )

        self.assertEqual(self._time_bands(decoded[0]), {"am_peak", "midday"})
        self.assertEqual(self._time_bands(decoded[1]), {"all_day"})
        # Same layer name in both, so the frontend can point one layer config at either.
        for archive in decoded:
            layer = json.loads(json.loads(archive)["properties"]["json"])["vector_layers"][0]
            self.assertEqual(layer["id"], pmtiles.LAYER_NAME)

    def test_a_null_is_left_off_the_feature(self):
        frame = pd.concat(
            [
                _segments(n_traversals=3),
                _segments(time_bands=("midday",), shared_routes="1,2", terminal_section="last"),
            ],
            ignore_index=True,
        )
        frame.loc[0, "p50_running_time_seconds"] = nan
        with tempfile.TemporaryDirectory() as tmp_dir:
            tileset_path = Path(tmp_dir) / "segments.pmtiles"
            tileset_path.write_bytes(pmtiles.build_pmtiles_bytes(frame))
            decoded = subprocess.run(
                ["tippecanoe-decode", str(tileset_path)], capture_output=True, check=True, text=True
            ).stdout

        by_band = {
            feature["properties"]["time_band"]: feature["properties"]
            for tile in json.loads(decoded)["features"]
            for layer in tile["features"]
            for feature in layer["features"]
        }
        for column in (
            "shared_routes",
            "terminal_section",
            "p10_running_speed_mph",
            "p90_running_speed_mph",
            "p50_running_time_seconds",
        ):
            self.assertNotIn(column, by_band["am_peak"])
        self.assertEqual(by_band["midday"]["shared_routes"], "1,2")
        self.assertEqual(by_band["midday"]["terminal_section"], "last")
        self.assertEqual(by_band["midday"]["p10_running_speed_mph"], 14)
        self.assertEqual(by_band["midday"]["p50_running_time_seconds"], 80)

    def test_produces_a_dwells_layer_of_points(self):
        with tempfile.TemporaryDirectory() as tmp_dir:
            tileset_path = Path(tmp_dir) / "dwells.pmtiles"
            tileset_path.write_bytes(pmtiles.build_dwell_pmtiles_bytes(_dwells(time_bands=("am_peak", "midday"))))
            decoded = subprocess.run(
                ["tippecanoe-decode", str(tileset_path)], capture_output=True, check=True, text=True
            ).stdout

        layer = json.loads(json.loads(decoded)["properties"]["json"])["vector_layers"][0]
        self.assertEqual(layer["id"], pmtiles.DWELL_LAYER_NAME)
        self.assertEqual(set(layer["fields"]), set(pmtiles.DWELL_TILE_PROPERTIES) - {"day_type"})
        self.assertEqual(self._time_bands(decoded), {"am_peak", "midday"})

    @staticmethod
    def _time_bands(decoded: str) -> set[str]:
        return {
            feature["properties"]["time_band"]
            for tile in json.loads(decoded)["features"]
            for layer in tile["features"]
            for feature in layer["features"]
        }
