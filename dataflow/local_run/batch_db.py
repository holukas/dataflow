"""Database steps of local_run/scan_files_vars.py before an upload: check, and delete for --replace

Before any file is read:
- check: the database answers, each bucket exists, and its retention keeps the oldest
  data of the upload (older points would be rejected with HTTP 422);
- --replace: delete, per filegroup, the data of the whole range of the call in its bucket
  (tags site and filegroup): the full filegroup without -y or with '-y all', everything from
  a year on with '-y 2020-', else the requested years (or month), in UTC. Afterwards the
  bucket holds exactly what the current configs produce from the files of that range, without
  old series (e.g. with other units) or old points; also years without a folder are cleared.

InfluxDB 2 deletes by time range and a predicate on tags (not by field, no OR). The
filegroup tag of the data is 'filegroup' of the filetype configs; --replace refuses a
filegroup whose filetypes have another 'filegroup' value, so the delete cannot hit data of
another filegroup. With a start year, points of a file before it in UTC (e.g. the first hour
of a 2020 file in UTC+1 is 2019-12-31 23:00 UTC) are not deleted, the upload overwrites them.
"""
import datetime as dt
from pathlib import Path

from influxdb_client import InfluxDBClient

from ..filetypereader.funcs import get_conf_filetypes, read_configfile
from ..main import RunError

DELETE_COLS = ['bucket', 'predicate', 'start', 'stop', 'status']


def bucket_of(job: dict) -> str:
    """Bucket of a job, the same rule as FileScanner.db_bucket"""
    return 'a' if job.get('testupload') else f"{job['site']}_{job['datatype']}"


def _period_utc(year: int, month: int = None) -> tuple[dt.datetime, dt.datetime]:
    """(first, last second) of a year or month in UTC"""
    utc = dt.timezone.utc
    if month:
        start = dt.datetime(year, month, 1, tzinfo=utc)
        nxt = dt.datetime(year + (month == 12), month % 12 + 1, 1, tzinfo=utc)
    else:
        start, nxt = dt.datetime(year, 1, 1, tzinfo=utc), dt.datetime(year + 1, 1, 1, tzinfo=utc)
    return start, nxt - dt.timedelta(seconds=1)


# Time range of 'all data': InfluxDB stores 1677 to 2262, data of a logger is far inside this
_ALL_START = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)
_ALL_STOP = dt.datetime(2100, 1, 1, tzinfo=dt.timezone.utc) - dt.timedelta(seconds=1)


def delete_ranges(years, month: int = None) -> list[tuple[dt.datetime, dt.datetime]]:
    """Time ranges (UTC) to delete for the years of a call (see scan_files_vars.parse_years):
    None or ('from', 0): all data; ('from', year): from that year on; a list of years:
    consecutive years as one range; with a month (one year): that month"""
    if years is None or (isinstance(years, tuple) and not years[1]):
        return [(_ALL_START, _ALL_STOP)]
    if isinstance(years, tuple):
        return [(_period_utc(years[1])[0], _ALL_STOP)]
    if month:
        return [_period_utc(int(years[0]), month)]
    ranges, years = [], sorted(int(y) for y in years)
    first = prev = years[0]
    for y in years[1:] + [None]:
        if y is not None and y == prev + 1:
            prev = y
            continue
        ranges.append((_period_utc(first)[0], _period_utc(prev)[1]))
        if y is not None:
            first = prev = y
    return ranges


def plan_deletes(jobs: list, dirconf: Path, years, month: int = None) -> list[dict]:
    """Deletes per filegroup of the call (not per job): bucket, predicate (site and filegroup tags),
    start and stop in UTC, for the whole range of the call (delete_ranges)

    Raises RunError if the filetypes of a filegroup write another filegroup tag.
    """
    deletes, seen = [], set()
    for j in jobs:
        key = (bucket_of(j), j['site'], j['datatype'], j['filegroup'])
        if key in seen:
            continue
        seen.add(key)
        root = Path(dirconf) / 'filegroups' / j['datatype']
        folder = root / j['site'] / j['filegroup'] if j['datatype'] == 'raw' else root / j['filegroup']
        tags = {conf.get('filegroup') for conf in get_conf_filetypes(folder=folder).values()}
        if tags != {j['filegroup']}:
            raise RunError(f"--replace is not possible for {j['site']} {j['filegroup']}: its filetypes write the "
                           f"filegroup tags {sorted(map(str, tags))}, a delete by filegroup could hit other data. "
                           f"Fix 'filegroup' in the filetype configs of {folder}")
        for start, stop in delete_ranges(years, month):
            deletes.append(dict(bucket=key[0], predicate=f'site="{j["site"].upper()}" AND filegroup="{j["filegroup"]}"',
                                start=start, stop=stop, status='planned'))
    return deletes


def prepare_upload(dirconf: Path, buckets: set, earliest: dt.datetime | None, deletes: list[dict]) -> None:
    """Check the database and the buckets, then run the deletes (in order, stops at the first error)

    Raises RunError before any upload if the database or a bucket is not usable or a delete
    fails. The 'status' of each delete is updated ('deleted', 'FAILED: ...', 'not run').
    """
    conf = read_configfile(config_file=Path(f"{dirconf}_secret") / 'dbconf.yaml')
    # Long timeout: deleting a year of 1-minute data can take minutes
    with InfluxDBClient(url=conf['url'], token=conf['token'], org=conf['org'], timeout=900_000) as client:
        if not client.ping():
            raise RunError(f"The database does not answer: {conf['url']}")
        now = dt.datetime.now(dt.timezone.utc)
        for b in sorted(buckets):
            bucket = client.buckets_api().find_bucket_by_name(b)
            if bucket is None:
                raise RunError(f"Bucket '{b}' does not exist in the database {conf['url']}")
            every = max([r.every_seconds or 0 for r in (bucket.retention_rules or [])], default=0)
            if every and earliest and earliest < now - dt.timedelta(seconds=every):
                raise RunError(f"Bucket '{b}' keeps data for {every // 86400} days only, the upload starts "
                               f"{earliest:%Y-%m-%d}: older points would be rejected")
        delete_api = client.delete_api()
        for i, d in enumerate(deletes):
            try:
                delete_api.delete(start=d['start'], stop=d['stop'], predicate=d['predicate'], bucket=d['bucket'],
                                  org=conf['org'])
                d['status'] = 'deleted'
                print(f"  deleted  {d['bucket']}  {d['predicate']}  {d['start']:%Y-%m-%d} .. {d['stop']:%Y-%m-%d}")
            except Exception as e:
                d['status'] = f"FAILED: {type(e).__name__}: {e}"
                for rest in deletes[i + 1:]:
                    rest['status'] = 'not run'
                raise RunError(f"Delete failed ({d['bucket']}, {d['predicate']}, {d['start']:%Y-%m-%d}): "
                               f"{type(e).__name__}: {e}. No file was uploaded.")
