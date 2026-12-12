# 🏮 MBTA Performance Processing (LAMPLighter)

Scripts for processing MBTA performance data both from LAMP and from monthly historical files

## Setup

### Requirements

- Python 3.14 (with [mise](https://mise.jdx.dev): `mise trust && mise install`, pinned in `.python-version`)
- [uv](https://docs.astral.sh/uv/) - Fast Python package manager
  - Install: `curl -LsSf https://astral.sh/uv/install.sh | sh`
  - Verify: `uv --version`

### Installation

1. Install dependencies:

   ```shell
   uv sync --group dev
   ```

2. Set up pre-commit hooks:

   ```shell
   uv run pre-commit install
   ```

3. Configure AWS credentials (required for running locally):
   - Add `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` to your shell environment, OR
   - Configure with awscli: `aws configure`

## Development

### Testing

Run tests with pytest. The bus segment tests need the `geo` dependency group, and the PMTiles tests also need [tippecanoe](https://github.com/felt/tippecanoe) (they're skipped without it):

```shell
uv sync --group dev --group geo
uv run pytest mbta-performance
```

### Linting & Formatting

Check code style with Ruff:

```shell
uv run ruff check mbta-performance
uv run ruff format mbta-performance
```

## Run Locally

If you want more verbose logging and debug info, export `DEBUG` as log level. However this will heavily pollute logs with s3transfer and botocore logs.

```shell
export LOG_LEVEL="DEBUG"
```

Local backfills must use the GTFS cache shared by every TransitMatters repo. Point `GTFS_DATA_DIR` at it: sqlite feeds go in `$GTFS_DATA_DIR/sqlite_feeds` and historic archives in `$GTFS_DATA_DIR/gtfs_archives`. The LAMP rail and bus backfills exit without it. Don't point `LOCAL_ARCHIVE_PATH` anywhere else: most of `s3://tm-gtfs` is in Glacier Instant Retrieval, billed per GB read, plus S3 egress to your machine, so a full backfill that misses the cache costs ~$17 and ~200 GB of disk. (The daily ingests keep just the current feed in `gtfs_feeds/` under the system temp directory, as in Lambda.)

```shell
export GTFS_DATA_DIR="$HOME/transitmatters-gtfs"
```

### Run today's LAMP ingest

```shell
uv run python -m mbta-performance.chalicelib.lamp.ingest
```

### Backfill LAMP

```shell
uv run python -m mbta-performance.chalicelib.lamp.backfill.main
```

### Missed days

The daily rail and bus "yesterday" jobs write a marker for each service date they finish, at `s3://tm-mbta-performance/Events-lamp/ingest-markers/{daily-data,bus-daily-data}/YYYY-MM-DD.json`. Each run also retries any day in the last 7 that has no marker, and fails the Lambda if a day fails, so Datadog shows it. A day older than that needs the backfill script. To stop a day from being retried (for example, one LAMP will never publish), write its marker by hand:

```shell
echo '{"service_date": "2026-11-10", "files": 0, "note": "skipped by hand"}' | \
  aws s3 cp - s3://tm-mbta-performance/Events-lamp/ingest-markers/bus-daily-data/2026-11-10.json
```

### Monthly (historic) data

Monthly updates for rapid transit, bus, and ferry use their own runbook, covering processing, S3 upload, verification, and the dashboard follow-ups. See [`mbta-performance/chalicelib/historic/README.md`](mbta-performance/chalicelib/historic/README.md).

```shell
uv run python -m mbta-performance.chalicelib.historic.status
```
