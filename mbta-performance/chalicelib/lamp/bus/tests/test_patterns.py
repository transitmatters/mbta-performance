import unittest
from datetime import date
from unittest import mock

import pandas as pd

from .. import patterns

SERVICE_DATE = date(2026, 11, 10)
LAT = 42.35

# A straight shape along one latitude, with a stop on each point.
SHAPE_LONS = [-71.10, -71.095, -71.09]
STOP_LONS = {"a": -71.10, "b": -71.095, "c": -71.09}
STOP_SPACING_M = 412


def make_trip(trip_id="t1", route_pattern_id="1-0", shape_id="sh1", route_id="1", direction_id=0):
    return {
        "trip_id": trip_id,
        "route_id": route_id,
        "direction_id": direction_id,
        "shape_id": shape_id,
        "route_pattern_id": route_pattern_id,
    }


def make_stop_times(trip_id="t1", stop_ids=("a", "b", "c")):
    return [{"trip_id": trip_id, "stop_id": stop_id, "stop_sequence": i + 1} for i, stop_id in enumerate(stop_ids)]


def make_shape(shape_id="sh1", lons=SHAPE_LONS):
    return [
        {"shape_id": shape_id, "shape_pt_lat": LAT, "shape_pt_lon": lon, "shape_pt_sequence": i + 1}
        for i, lon in enumerate(lons)
    ]


def make_stop(stop_id, lon, lat=LAT):
    return {"stop_id": stop_id, "stop_name": f"Stop {stop_id.upper()}", "stop_lat": lat, "stop_lon": lon}


def build(trips=None, stop_times=None, stops=None, shapes=None, route_pattern_ids=None):
    """Run build_pattern_geometry on a small GTFS slice instead of the archive."""
    gtfs = {
        "trips": pd.DataFrame(trips or [make_trip()]),
        "stop_times": pd.DataFrame(stop_times or make_stop_times()),
        "stops": pd.DataFrame(stops or [make_stop(stop_id, lon) for stop_id, lon in STOP_LONS.items()]),
        "shapes": pd.DataFrame(shapes or make_shape()),
    }
    with mock.patch.object(patterns, "load_gtfs_slice", return_value=gtfs):
        return patterns.build_pattern_geometry(SERVICE_DATE, route_pattern_ids)


class TestRepresentativeTrips(unittest.TestCase):
    def test_uses_the_lowest_trip_id_for_each_pattern(self):
        # t2 is listed first but skips stop b, so its geometry would differ.
        geometry = build(
            trips=[make_trip("t2"), make_trip("t1")],
            stop_times=make_stop_times("t2", ["a", "c"]) + make_stop_times("t1"),
        )

        self.assertEqual(geometry.diagnostics["patterns_requested"], 1)
        self.assertEqual(list(geometry.stop_positions.stop_id), ["a", "b", "c"])

    def test_filters_by_route_pattern_id(self):
        trips = [make_trip("t1", "1-0"), make_trip("t2", "1-1")]
        stop_times = make_stop_times("t1") + make_stop_times("t2")

        everything = build(trips=trips, stop_times=stop_times)
        filtered = build(trips=trips, stop_times=stop_times, route_pattern_ids={"1-1"})

        self.assertEqual(set(everything.segments.route_pattern_id), {"1-0", "1-1"})
        self.assertEqual(set(filtered.segments.route_pattern_id), {"1-1"})
        self.assertEqual(set(filtered.stop_positions.route_pattern_id), {"1-1"})

    def test_ignores_trips_with_no_pattern_or_shape(self):
        geometry = build(
            trips=[make_trip("t1"), make_trip("t2", route_pattern_id=None), make_trip("t3", "1-1", shape_id=None)],
            stop_times=make_stop_times("t1") + make_stop_times("t2") + make_stop_times("t3"),
        )

        self.assertEqual(geometry.diagnostics["patterns_requested"], 1)
        self.assertEqual(set(geometry.segments.route_pattern_id), {"1-0"})
        self.assertEqual(geometry.diagnostics["skipped"], {})


class TestStopPositions(unittest.TestCase):
    def test_has_one_row_per_stop_with_increasing_distances(self):
        positions = build().stop_positions

        self.assertEqual(list(positions.stop_id), ["a", "b", "c"])
        self.assertEqual(list(positions.stop_sequence), [1, 2, 3])
        self.assertTrue(positions.shape_distance_m.is_monotonic_increasing)
        for distance, expected in zip(positions.shape_distance_m, [0, STOP_SPACING_M, 2 * STOP_SPACING_M]):
            self.assertAlmostEqual(distance, expected, delta=1)

    def test_orders_stops_by_stop_sequence(self):
        geometry = build(stop_times=make_stop_times()[::-1])

        self.assertEqual(list(geometry.stop_positions.stop_id), ["a", "b", "c"])


class TestSegments(unittest.TestCase):
    def test_has_one_row_per_consecutive_stop_pair(self):
        segments = build(trips=[make_trip(direction_id=1)]).segments

        self.assertEqual(list(segments.from_stop_id), ["a", "b"])
        self.assertEqual(list(segments.to_stop_id), ["b", "c"])
        self.assertEqual(list(segments.from_stop_name), ["Stop A", "Stop B"])
        self.assertEqual(list(segments.to_stop_name), ["Stop B", "Stop C"])
        self.assertEqual(list(segments.from_stop_sequence), [1, 2])
        self.assertEqual(list(segments.route_id), ["1", "1"])
        self.assertEqual(list(segments.direction_id), [1, 1])

    def test_length_is_the_difference_between_stop_positions(self):
        geometry = build()
        distances = list(geometry.stop_positions.shape_distance_m)

        for i, length in enumerate(geometry.segments.segment_length_m):
            self.assertAlmostEqual(length, distances[i + 1] - distances[i], places=6)
            self.assertAlmostEqual(length, STOP_SPACING_M, delta=1)

    def test_coordinates_are_lon_lat(self):
        first, second = build().segments.coordinates

        for coordinates, lons in [(first, SHAPE_LONS[:2]), (second, SHAPE_LONS[1:])]:
            self.assertEqual(len(coordinates), 2)
            for (lon, lat), expected_lon in zip(coordinates, lons):
                self.assertAlmostEqual(lon, expected_lon, places=6)
                self.assertAlmostEqual(lat, LAT, places=6)


class TestSkipped(unittest.TestCase):
    """A bad pattern is counted and left out, without affecting the good pattern next to it."""

    def build_with_bad_pattern(self, stop_times=None, shapes=None, stops=None):
        geometry = build(
            trips=[make_trip("t1"), make_trip("t2", "bad", shape_id="sh2")],
            stop_times=make_stop_times("t1") + (make_stop_times("t2") if stop_times is None else stop_times),
            shapes=make_shape("sh1") + (make_shape("sh2") if shapes is None else shapes),
            stops=stops,
        )
        self.assertEqual(set(geometry.segments.route_pattern_id), {"1-0"})
        self.assertEqual(set(geometry.stop_positions.route_pattern_id), {"1-0"})
        self.assertEqual(geometry.diagnostics["patterns_requested"], 2)
        self.assertEqual(geometry.diagnostics["patterns_with_geometry"], 1)
        return geometry.diagnostics["skipped"]

    def test_missing_shape(self):
        self.assertEqual(self.build_with_bad_pattern(shapes=[]), {"missing stop_times or shape": 1})

    def test_missing_stop_times(self):
        self.assertEqual(self.build_with_bad_pattern(stop_times=[]), {"missing stop_times or shape": 1})

    def test_shape_with_one_point(self):
        shapes = make_shape("sh2", lons=SHAPE_LONS[:1])

        self.assertEqual(self.build_with_bad_pattern(shapes=shapes), {"missing stop_times or shape": 1})

    def test_fewer_than_two_stops_with_coordinates(self):
        stops = [make_stop(stop_id, lon) for stop_id, lon in STOP_LONS.items()] + [make_stop("d", None, lat=None)]
        skipped = self.build_with_bad_pattern(stop_times=make_stop_times("t2", ["a", "d"]), stops=stops)

        self.assertEqual(skipped, {"fewer than two locatable stops": 1})

    def test_consecutive_stops_at_the_same_point(self):
        stops = [make_stop("a", -71.10), make_stop("b", -71.095), make_stop("b2", -71.095), make_stop("c", -71.09)]
        geometry = build(stop_times=make_stop_times(stop_ids=["a", "b", "b2", "c"]), stops=stops)

        self.assertEqual(geometry.diagnostics["skipped"], {"non-advancing segment": 1})
        self.assertEqual(len(geometry.stop_positions), 4)
        self.assertEqual(
            list(zip(geometry.segments.from_stop_id, geometry.segments.to_stop_id)), [("a", "b"), ("b2", "c")]
        )
