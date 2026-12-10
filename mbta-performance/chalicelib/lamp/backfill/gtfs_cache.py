"""The GTFS feed cache that local LAMP backfills share with every other TransitMatters repo.

Most of s3://tm-gtfs is in Glacier Instant Retrieval, billed per GB read, and downloading to a laptop
also pays S3 egress. A full backfill that misses the shared cache re-downloads ~200 GB of feeds: in
Dec 2026 that cost ~$17 and filled the disk. So the backfills refuse to run without it.
"""

import os
import sys

SETUP_HINT = (
    "Set GTFS_DATA_DIR to the shared TransitMatters GTFS cache (e.g. export GTFS_DATA_DIR=~/transitmatters-gtfs). "
    "Without it this backfill downloads every feed it needs from s3://tm-gtfs, which is mostly Glacier "
    "Instant Retrieval: a full run costs ~$17 and ~200 GB of disk."
)


def local_archive_path() -> str:
    """Where a backfill keeps GTFS feeds: LOCAL_ARCHIVE_PATH if set, else $GTFS_DATA_DIR/sqlite_feeds.

    Exits with setup instructions when neither is set.
    """
    explicit = os.environ.get("LOCAL_ARCHIVE_PATH")
    if explicit:
        return explicit
    gtfs_data_dir = os.environ.get("GTFS_DATA_DIR")
    if not gtfs_data_dir:
        sys.exit(SETUP_HINT)
    path = os.path.join(os.path.expanduser(gtfs_data_dir), "sqlite_feeds")
    # mbta-gtfs-sqlite only creates the last path component itself
    os.makedirs(path, exist_ok=True)
    return path
