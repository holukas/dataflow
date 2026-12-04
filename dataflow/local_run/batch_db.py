"""Database steps of local_run/scan_files_vars.py before an upload: check, and delete for --replace

Before any file is read:
- check: the database answers, each bucket exists, and its retention keeps the oldest
  data of the upload (older points would be rejected with HTTP 422);
- --replace: delete the data of each job in its bucket: the tags site and filegroup of the
  job, the calendar year (or month) of the job in UTC. Afterwards the upload writes exactly
  what the current configs produce, without old series (e.g. with other units) or old points.

InfluxDB 2 deletes by time range and a predicate on tags (not by field, no OR). The
filegroup tag of the data is 'filegroup' of the filetype configs; --replace refuses a
filegroup whose filetypes have another 'filegroup' value, so the delete cannot hit data of
another filegroup. Points of a file that lie outside the year in UTC (e.g. the first hour of
a 2026 file in UTC+1 is 2025-12-31 23:00 UTC) are not deleted, the upload overwrites them.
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


def plan_deletes(jobs: list, dirconf: Path) -> list[dict]:
    """One delete per job: bucket, predicate (site and filegroup tags), start and stop in UTC

    Raises RunError if a job has no year, or its filetypes write another filegroup tag.
    """
    deletes = []
    for j in jobs:
        if not j.get('year'):
            raise RunError(f"--replace needs years (-y): {j['site']} {j['filegroup']} has no year")
        root = Path(dirconf) / 'filegroups' / j['datatype']
        folder = root / j['site'] / j['filegroup'] if j['datatype'] == 'raw' else root / j['filegroup']
        tags = {conf.get('filegroup') for conf in get_conf_filetypes(folder=folder).values()}
        if tags != {j['filegroup']}:
            raise RunError(f"--replace is not possible for {j['site']} {j['filegroup']}: its filetypes write the "
                           f"filegroup tags {sorted(map(str, tags))}, a delete by filegroup could hit other data. "
                           f"Fix 'filegroup' in the filetype configs of {folder}")
        start, stop = _period_utc(int(j['year']), j.get('month'))
        deletes.append(dict(bucket=bucket_of(j), predicate=f'site="{j["site"].upper()}" AND filegroup="{j["filegroup"]}"',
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
