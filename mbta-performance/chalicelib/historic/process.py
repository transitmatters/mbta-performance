import calendar
import pathlib
import uuid
from datetime import date, datetime

import pandas as pd

from .constants import (
    CSV_FIELDS,
    arrival_field_mapping,
    departure_field_mapping,
    BOSTON_FERRY_TERMINALS,
    LOOP_DIRECTION_ID,
    LOOP_FERRY_ROUTES,
    inbound_outbound,
    station_mapping,
    unofficial_ferry_labels_map,
)
from .constants import HISTORIC_COLUMNS_PRE_LAMP as HISTORIC_COLUMNS
from .gtfs_archive import add_gtfs_headways


def whole_months(start_date: date | None, end_date: date | None) -> tuple[date | None, date | None]:
    """
    Widen [start_date, end_date] to whole calendar months: start on the 1st, end on the month's last day.

    Outputs are one file per (stop, month), and uploading one replaces that whole month in S3. A range that starts or
    ends mid-month would write a file holding only the days in range, and uploading it would drop the rest of the month.
    """
    if start_date is not None:
        start_date = start_date.replace(day=1)
    if end_date is not None:
        end_date = end_date.replace(day=calendar.monthrange(end_date.year, end_date.month)[1])
    return start_date, end_date


def process_events(
    input_csv: str,
    outdir: str,
    nozip: bool = False,
    columns: list = HISTORIC_COLUMNS,
    start_date=None,
    end_date=None,
):
    df = pd.read_csv(
        input_csv,
        usecols=columns,
        parse_dates=["service_date"],
        dtype={
            "route_id": "str",
            "trip_id": "str",
            "stop_id": "str",
            "vehicle_id": "str",
            "vehicle_label": "str",
            "event_time": "int",
        },
    )

    start_date, end_date = whole_months(start_date, end_date)
    if start_date is not None:
        df = df[df["service_date"].dt.date >= start_date]
    if end_date is not None:
        df = df[df["service_date"].dt.date <= end_date]
    if df.empty:
        return

    df["event_time"] = df["service_date"] + pd.to_timedelta(df["event_time_sec"], unit="s")
    df.drop(columns=["event_time_sec"], inplace=True)
    # 2025+ source files have some events (mostly NONREV trips) with event_time "NA". They'd be written with
    # an empty event_time, which the Data Dashboard can't parse, so leave them out.
    df = df.dropna(subset=["event_time"])

    if "sync_stop_sequence" in df.columns:
        df.rename(columns={"sync_stop_sequence": "stop_sequence"}, inplace=True)

    # Days GTFS can't cover are kept without benchmarks. Anything else it raises is a bug, and
    # writing the whole file without benchmarks would overwrite good ones in S3 on upload.
    df = add_gtfs_headways(df)

    # Write to disk
    to_disk(df, outdir, nozip)


def to_disk(df: pd.DataFrame, outdir, nozip=False):
    """
    For each service_date/stop_id/direction/route group, we write the events to disk.
    """
    service_date_month = pd.Grouper(key="service_date", freq="1ME")
    grouped = df.groupby([service_date_month, "stop_id"])

    for name, events in grouped:
        service_date, stop_id = name

        fname = pathlib.Path(
            outdir,
            "Events",
            "monthly-data",
            str(stop_id),
            f"Year={service_date.year}",
            f"Month={service_date.month}",
            "events.csv.gz",
        )
        fname.parent.mkdir(parents=True, exist_ok=True)
        # set mtime to 0 in gzip header for determinism (so we can re-gen old routes, and rsync to s3 will ignore)
        events.to_csv(fname, index=False, compression={"method": "gzip", "mtime": 0} if not nozip else None)


def to_disk_ferry(df: pd.DataFrame, outdir: str, nozip: bool = False):
    """
    For each service_date/stop_id/direction/route group, we write the events to disk.
    Uses monthly ferry data structure: monthly-ferry-data/{route_id}|{direction_id}|{stop_id}/Year={year}/Month={month}/events.csv.gz
    """
    monthly_service_date = pd.Grouper(key="service_date", freq="1ME")
    grouped = df.groupby([monthly_service_date, "stop_id", "direction_id", "route_id"])

    for name, events in grouped:
        service_date, stop_id, direction_id, route_id = name

        fname = pathlib.Path(
            outdir,
            "Events",
            "monthly-ferry-data",
            f"{route_id}|{direction_id}|{stop_id}",
            f"Year={service_date.year}",
            f"Month={service_date.month}",
            "events.csv.gz",
        )
        fname.parent.mkdir(parents=True, exist_ok=True)
        # set mtime to 0 in gzip header for determinism (so we can re-gen old routes, and rsync to s3 will ignore)
        events.to_csv(fname, index=False, compression={"method": "gzip", "mtime": 0} if not nozip else None)


# Columns that identify a ferry trip in the source, for trips it has no trip_id for
FERRY_TRIP_KEY = ["service_date", "route_id", "departure_terminal", "arrival_terminal", "mbta_sched_departure"]


def fill_missing_ferry_trip_ids(df: pd.DataFrame) -> pd.DataFrame:
    """
    Give trips without a trip_id (most F2H and F4 trips since 2022) one derived from the trip, so a rerun writes
    the same files and the upload skips months that didn't change. uuid5 is a hash, so the same trip gets the
    same id every time. Rows that share a FERRY_TRIP_KEY (mostly midnight placeholders) are numbered after
    sorting by everything else that's written out, so the numbering doesn't depend on their order in the file.
    """
    other_output_columns = ["actual_departure", "actual_arrival", "vessel_time_slot", "travel_direction"]
    missing = df[df["trip_id"].isna()].sort_values(FERRY_TRIP_KEY + other_output_columns)
    occurrence = missing.groupby(FERRY_TRIP_KEY, dropna=False).cumcount()
    parts = [missing[col].astype(str) for col in FERRY_TRIP_KEY] + [occurrence.astype(str)]
    names = parts[0].str.cat(parts[1:], sep="|", na_rep="")

    df = df.copy()
    # An all-NaN trip_id column reads as float64, which pandas 3 won't silently upcast for strings
    df["trip_id"] = df["trip_id"].astype(object)
    df.loc[missing.index, "trip_id"] = [str(uuid.uuid5(uuid.NAMESPACE_OID, name)) for name in names]
    return df


def process_ferry(
    path_to_csv_file: str,
    outdir: str,
    nozip: bool = False,
    start_date=None,
    end_date=None,
):
    # read data, convert to datetime
    df = pd.read_csv(path_to_csv_file, low_memory=False)

    leaves_boston = df["departure_terminal"].isin(BOSTON_FERRY_TERMINALS)
    df["travel_direction"] = df["travel_direction"].fillna(leaves_boston.map({True: "From Boston", False: "To Boston"}))

    # Make sure these columns have data
    df = df.dropna(
        subset=[
            "travel_direction",
            "departure_terminal",
            "mbta_sched_arrival",
            "mbta_sched_departure",
            "actual_departure",
            "actual_arrival",
        ]
    )

    # Scheduled times and service dates are UTC; convert them to Eastern
    df["mbta_sched_arrival"] = pd.to_datetime(df["mbta_sched_arrival"], errors="coerce").dt.tz_convert(tz="US/Eastern")
    df["mbta_sched_departure"] = pd.to_datetime(df["mbta_sched_departure"], errors="coerce").dt.tz_convert(
        tz="US/Eastern"
    )
    # Actual times are already Eastern wall-clock time, and are written out that way. Leave them naive: localizing
    # them gains nothing, and fails on times in the hour the clocks change.
    df["actual_departure"] = pd.to_datetime(df["actual_departure"], format="mixed", errors="coerce")
    df["actual_arrival"] = pd.to_datetime(df["actual_arrival"], format="mixed", errors="coerce")
    df["service_date"] = pd.to_datetime(df["service_date"], errors="coerce").dt.tz_convert(tz="US/Eastern")

    # Apply date range filtering if specified
    start_date, end_date = whole_months(start_date, end_date)
    if start_date or end_date:
        print("Filtering data by date range (whole months)...")
        original_count = len(df)

        if start_date:
            df = df[df["service_date"].dt.date >= start_date]
            print(f"After start date filter ({start_date}): {len(df)} rows")

        if end_date:
            df = df[df["service_date"].dt.date <= end_date]
            print(f"After end date filter ({end_date}): {len(df)} rows")

        print(f"Filtered from {original_count} to {len(df)} rows")

        if len(df) == 0:
            print("No data remaining after date filtering. Exiting.")
            return

    df = fill_missing_ferry_trip_ids(df)

    # Convert To Boston/From Boston to Inbound/Outbound Values
    df["travel_direction"] = df["travel_direction"].replace(inbound_outbound)
    df = df.infer_objects()
    # Convert direction_id to integer to ensure outputs are integers
    df["travel_direction"] = pd.to_numeric(df["travel_direction"])
    df.loc[df["route_id"].isin(LOOP_FERRY_ROUTES), "travel_direction"] = LOOP_DIRECTION_ID
    # Replace terminal values with GTFS Approved Values
    df["departure_terminal"] = df["departure_terminal"].replace(station_mapping)
    df["arrival_terminal"] = df["arrival_terminal"].replace(station_mapping)
    # Replace Route_ids based on mapping
    df["route_id"] = df["route_id"].replace(unofficial_ferry_labels_map)

    # Subset dataframe to just arrival and departure event data - create copies to avoid warnings
    arrival_events = df[arrival_field_mapping.keys()].copy()
    departure_events = df[departure_field_mapping.keys()].copy()

    arrival_events.rename(columns=arrival_field_mapping, inplace=True)
    departure_events.rename(columns=departure_field_mapping, inplace=True)

    # Add missing columns with default values
    for events_df in [arrival_events, departure_events]:
        events_df["stop_sequence"] = None
        events_df["vehicle_label"] = None
        events_df["vehicle_consist"] = None

    # Add event_type to distinguish between arrivals and departures
    arrival_events.loc[:, "event_type"] = "ARR"
    departure_events.loc[:, "event_type"] = "DEP"

    arrival_events = arrival_events[CSV_FIELDS]
    departure_events = departure_events[CSV_FIELDS]
    df = pd.concat([arrival_events, departure_events])

    # Convert service_date to proper datetime format for grouping in to_disk()
    # Keep as datetime but normalize to service date (date portion only) in Eastern timezone
    df["service_date"] = df["service_date"].dt.tz_localize(None)
    df.loc[:, "service_date"] = df["service_date"].dt.strftime("%Y-%m-%d")
    df.loc[:, "event_time"] = df["event_time"].dt.strftime("%Y-%m-%d %H:%M:%S")

    # Calculate GTFS headways once for all events
    # This adds scheduled_tt and scheduled_headway (see process_events on why errors aren't caught)
    df = add_gtfs_headways(df)

    # Load route constants and add stop sequence information
    # route_dicts = load_constants()
    # events = add_stop_sequence_to_dataframe(events, route_dicts)

    to_disk_ferry(df, outdir, nozip)


# Below this many rows the hour-of-day signal is too thin to trust; fall back to the known shifted window
MIN_ROWS_FOR_TZ_DETECTION = 10_000
# Months the MBTA publishes as Eastern + 5 hours (the 2024 file, last updated January 2025); Eastern otherwise,
# including 2025 and January 2026 as republished in October 2026.
BUS_SHIFTED_WINDOW = (datetime(2024, 6, 1), datetime(2025, 1, 1))
BUS_SHIFT = pd.Timedelta(hours=5)


def bus_times_are_shifted(actual: pd.Series, first_service_date) -> bool:
    """
    Whether a bus file's "Z"-suffixed times are Eastern wall-clock time plus 5 hours, or Eastern wall-clock time.

    The shifted files are 5 hours ahead all year, as if converted from Eastern at standard time: the same as UTC
    in winter, but an hour past UTC under daylight time, so they can't be read as UTC. The MBTA has switched
    between the two without notice, so detect it from the data: bus service is quietest around 2-4am local.
    Shifted, that lull shows up at 7-9; otherwise at 2-4.
    """
    if len(actual) >= MIN_ROWS_FOR_TZ_DETECTION:
        hours = actual.dt.hour
        return hours.between(7, 9).sum() < hours.between(2, 4).sum()
    return BUS_SHIFTED_WINDOW[0] <= first_service_date < BUS_SHIFTED_WINDOW[1]


def load_bus_data(input_csv: str, routes: list = None):
    """
    Loads in the below format and makes some adjustments for processing.
    - Filter only points with actual trip data
    - Trim leading 0s from route_id
    - Select only route_ids in `routes`
    - Set scheduled/actual times to be on service_date, not 1900-01-01
    - Map direction_id (Outbound -> 0, Inbound -> 1)

    "service_date", "route_id", "direction",  "half_trip_id", "stop_id",  "time_point_id",  "time_point_order", "point_type",   "standard_type",  "scheduled",            "actual",               "scheduled_headway",  "headway"
    2020-01-15,     "01",       "Inbound",    46374001,       67,         "maput",                2,            "Midpoint",     "Schedule",       1900-01-01 05:08:00,    1900-01-01 05:09:07,      -5,                   NA,NA
    2020-01-15,     "01",       "Inbound",    46374001,       110,        "hhgat",                1,            "Startpoint",   "Schedule",       1900-01-01 05:05:00,    1900-01-01 05:04:34,      26,                   NA,NA
    2020-01-15,     "01",       "Inbound",    46374001,       72,         "cntsq",                3,            "Midpoint",     "Schedule",       1900-01-01 05:11:00,    1900-01-01 05:12:01,      -22,                    NA,NA
    2020-01-15,     "01",       "Inbound",    46374001,       75,         "mit",                  4,            "Midpoint",     "Schedule",       1900-01-01 05:14:00,    1900-01-01 05:14:58,      -25,                    NA,NA
    2020-01-15,     "01",       "Inbound",    46374001,       79,         "hynes",                5,            "Midpoint",     "Schedule",       1900-01-01 05:18:00,    1900-01-01 05:18:45,      32,                   NA,NA
    2020-01-15,     "01",       "Inbound",    46374001,       187,        "masta",                6,            "Midpoint",     "Schedule",       1900-01-01 05:20:00,    1900-01-01 05:21:04,      -33,                    NA,NA
    2020-01-15,     "01",       "Inbound",    46374045,       110,        "hhgat",                1,            "Startpoint",   "Headway",        1900-01-01 05:20:00,    1900-01-01 05:20:45,      NA,                   900,971
    """
    # The old headers go in the dtypes too, so 2020 Q4 (the only PascalCase file) reads its IDs the same way
    string_columns = ["service_date", "route_id", "direction", "stop_id", "ServiceDate", "Route", "Direction", "Stop"]
    df = pd.read_csv(input_csv, dtype={col: str for col in string_columns})
    df.rename(
        columns={
            # This set of transformations covers prior-year bus data.
            "ServiceDate": "service_date",
            "Route": "route_id",
            "Direction": "direction_id",
            "HalfTripId": "half_trip_id",
            "Stop": "stop_id",
            "stop_name": "time_point_id",
            "stop_sequence": "time_point_order",
            "Timepoint": "time_point_id",
            "TimepointOrder": "time_point_order",
            "PointType": "point_type",
            "StandardType": "standard_type",
            "Scheduled": "scheduled",
            "Actual": "actual",
            "ScheduledHeadway": "scheduled_headway",
            "Headway": "headway",
            "direction": "direction_id",
        },
        inplace=True,
    )

    # We need to keep both "Headway" AND "Schedule": both can have timepoint data.
    df = df.loc[df.actual.notnull()]

    df.service_date = pd.to_datetime(df.service_date).dt.tz_localize(None)

    # Parse scheduled/actual times - they have 'Z' suffix, which doesn't mean UTC (see bus_times_are_shifted)
    df.scheduled = pd.to_datetime(df.scheduled, utc=True)
    df.actual = pd.to_datetime(df.actual, utc=True)

    # Detect on the whole file, before route filtering, so there are enough rows to be conclusive
    is_shifted = bus_times_are_shifted(df.actual, df.service_date.min())

    df.route_id = df.route_id.str.lstrip("0")
    if routes:
        df = df.loc[df.route_id.isin(routes)]
    df.stop_id = df.stop_id.astype(str)

    # Extract time components and days offset from the 1900-01-0X placeholder dates
    # Days offset handles after-midnight times (1900-01-02 = +1 day from service_date)
    scheduled_days_offset = pd.to_timedelta(df.scheduled.dt.day - 1, unit="D")
    actual_days_offset = pd.to_timedelta(df.actual.dt.day - 1, unit="D")
    scheduled_time = df.scheduled - df.scheduled.dt.normalize()
    actual_time = df.actual - df.actual.dt.normalize()

    # Eastern wall-clock time on the service date (despite the Z suffix)
    df.scheduled = df.service_date + scheduled_days_offset + scheduled_time
    df.actual = df.service_date + actual_days_offset + actual_time
    if is_shifted:
        # 5 hours ahead whatever the date, so take 5 hours off rather than converting from UTC with DST rules
        df.scheduled -= BUS_SHIFT
        df.actual -= BUS_SHIFT

    direction_id = df.direction_id.map({"Outbound": 0, "Inbound": 1})
    unknown = direction_id.isna()
    if unknown.all() and not df.empty:
        raise ValueError(f"No recognized direction in {input_csv}: {sorted(df.direction_id.astype(str).unique())[:10]}")
    if unknown.any():
        # A NaN makes direction_id float64, which merge_asof won't match against GTFS's int64.
        # These rows couldn't be written anyway: to_disk_bus groups by direction.
        print(
            f"Warning: dropping {unknown.sum()} rows of {input_csv} with an unrecognized direction: "
            f"{sorted(df.direction_id[unknown].astype(str).unique())[:10]}"
        )
        df = df[~unknown]
    df.direction_id = direction_id[~unknown].astype(int)

    return df


def process_bus_events(input_csv: str, outdir: str, routes: list = None, nozip: bool = False):
    """
    Process bus events from CSV file and save to disk.
    - Load and clean bus data
    - Transform to match rapid transit format
    - Add GTFS headways
    - Generate ARR/DEP events
    - Save to monthly bus data structure
    """
    data = load_bus_data(input_csv, routes)
    events = process_bus_events_data(data)
    to_disk_bus(events, outdir, nozip=nozip)


def process_bus_events_data(df: pd.DataFrame):
    """
    Take the tidied input data and rearrange the columns to match rapidtransit format.
    - Rename columns (trip_id, stop_sequence, event_time)
    - Remove extra columns
    - Add empty vehicle columns
    - Calculate event_type column with ARR and DEP entries
    """
    CSV_HEADER = [
        "service_date",
        "route_id",
        "trip_id",
        "direction_id",
        "stop_id",
        "stop_sequence",
        "vehicle_id",
        "vehicle_label",
        "event_type",
        "event_time",
        "scheduled_headway",
        "scheduled_tt",
    ]

    df = df.rename(columns={"half_trip_id": "trip_id", "time_point_order": "stop_sequence", "actual": "event_time"})
    df = df.drop(
        columns=["time_point_id", "standard_type", "scheduled", "scheduled_headway", "headway"], errors="ignore"
    )

    df = add_gtfs_headways(df)

    df["vehicle_id"] = ""
    df["vehicle_label"] = ""
    df["event_type"] = df.point_type.map({"Startpoint": ["DEP"], "Midpoint": ["ARR", "DEP"], "Endpoint": ["ARR"]})
    df = df.explode("event_type")
    df = df[CSV_HEADER]  # reorder

    return df


def to_disk_bus(df: pd.DataFrame, outdir: str, nozip: bool = False):
    """
    For each service_date/stop_id/direction/route group, we write the events to disk.
    Uses monthly bus data structure: monthly-bus-data/{route_id}-{direction_id}-{stop_id}/Year={year}/Month={month}/events.csv.gz
    """
    # Format datetime columns as strings in Eastern Time format (source data is Eastern Time)
    # This ensures consistent output and prevents downstream UTC misinterpretation
    df = df.copy()
    df["service_date"] = df["service_date"].dt.strftime("%Y-%m-%d")
    df["event_time"] = df["event_time"].dt.strftime("%Y-%m-%d %H:%M:%S")

    monthly_service_date = pd.to_datetime(df["service_date"])
    df["_month_group"] = monthly_service_date.dt.to_period("M")
    grouped = df.groupby(["_month_group", "stop_id", "direction_id", "route_id"])

    for name, events in grouped:
        month_group, stop_id, direction_id, route_id = name

        # Drop the internal grouping column before writing
        events = events.drop(columns=["_month_group"])

        fname = pathlib.Path(
            outdir,
            "Events",
            "monthly-bus-data",
            f"{route_id}-{direction_id}-{stop_id}",
            f"Year={month_group.year}",
            f"Month={month_group.month}",
            "events.csv.gz",
        )
        fname.parent.mkdir(parents=True, exist_ok=True)
        # set mtime to 0 in gzip header for determinism (so we can re-gen old routes, and rsync to s3 will ignore)
        events.to_csv(fname, index=False, compression={"method": "gzip", "mtime": 0} if not nozip else None)
