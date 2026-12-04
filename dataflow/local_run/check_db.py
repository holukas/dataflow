"""What is in the database for a site and a time range: series and points per filegroup (Flux, read only)

For checking uploads, e.g. that --replace deleted before it uploaded. Reads the database
settings from <dirconf>_secret/dbconf.yaml, like dataflow. Per site and filegroup tag:
number of series (measurement + tags + field), number of points, first and last time (UTC),
and whether a --replace of the site deletes it (tags site="<SITE>" and filegroup="<fg>").
Below that, per config_filetype tag: series, points, and whether the filetype is in the configs
(series of an old filetype name are left from an older upload).

    uv run python -m dataflow.local_run.check_db ch-aws --bucket a -y 2026 -m 3
    uv run python -m dataflow.local_run.check_db ch-aws --bucket ch-aws_raw -y 2026
    uv run python -m dataflow.local_run.check_db ch-hon --bucket ch-hon_raw -y 2020-

-y: one year, 'YYYY-' (from that year on) or 'all'. In the test bucket 'a' only data with the
site tag of the site is shown; in other buckets (one per site) all data, also with another or
without site tag, because a --replace does not delete it.

--write-marker (test bucket 'a' only): writes one point per filegroup in the middle of the
range (measurement '_deletetest', field 'marker', tags site and filegroup). An upload with
--replace of that range must delete it: the check shows 'marker: present' or 'gone'.
"""
import argparse
import datetime as dt
import sys
from pathlib import Path

from influxdb_client import InfluxDBClient
from influxdb_client.client.write_api import SYNCHRONOUS

from ..filetypereader.funcs import get_conf_filetypes, read_configfile

DIRCONF_DEFAULT = r'F:\dev\poet\configs'
MARKER = '_deletetest'
_UTC = dt.timezone.utc
# The same 'all data' range as batch_db.delete_ranges
_ALL_START = dt.datetime(1970, 1, 1, tzinfo=_UTC)
_ALL_STOP = dt.datetime(2100, 1, 1, tzinfo=_UTC)


def _range(year: str, month: int = None) -> tuple[dt.datetime, dt.datetime]:
    """[start, stop) in UTC (Flux range: stop is exclusive) of a year, 'YYYY-', 'all' or a month"""
    if year == 'all':
        return _ALL_START, _ALL_STOP
    if year.endswith('-'):
        return dt.datetime(int(year[:-1]), 1, 1, tzinfo=_UTC), _ALL_STOP
    y = int(year)
    if month:
        return (dt.datetime(y, month, 1, tzinfo=_UTC),
                dt.datetime(y + (month == 12), month % 12 + 1, 1, tzinfo=_UTC))
    return dt.datetime(y, 1, 1, tzinfo=_UTC), dt.datetime(y + 1, 1, 1, tzinfo=_UTC)


def _flux(bucket: str, start: dt.datetime, stop: dt.datetime, site: str | None, tail: str) -> str:
    filt = f'  |> filter(fn: (r) => r.site == "{site}")\n' if site else ''
    return (f'from(bucket: "{bucket}")\n'
            f'  |> range(start: {start:%Y-%m-%dT%H:%M:%SZ}, stop: {stop:%Y-%m-%dT%H:%M:%SZ})\n'
            f'{filt}{tail}')


def _config_filetypes(dirconf: Path, site: str) -> set:
    """Names of all filetypes of the site (raw) and of the processed filegroups in the configs"""
    folders = [p for p in (dirconf / 'filegroups' / 'raw' / site.lower()).glob('*') if p.is_dir()]
    folders += [p for p in (dirconf / 'filegroups' / 'processed').glob('*') if p.is_dir()]
    names = set()
    for f in folders:
        names.update(get_conf_filetypes(folder=f).keys())
    return names


def _fmt(t) -> str:
    return f"{t:%Y-%m-%d %H:%M}" if t else '-'


def main():
    parser = argparse.ArgumentParser(description="Series and points per filegroup of a site in the database (read only)")
    parser.add_argument('site', help="Site, e.g. ch-aws")
    parser.add_argument('--bucket', default='a', help="Bucket, e.g. a (test bucket) or ch-aws_raw")
    parser.add_argument('-y', '--year', required=True, help="Year, 'YYYY-' (from that year on) or 'all'")
    parser.add_argument('-m', '--month', type=int, default=None, help="Month (needs one year)")
    parser.add_argument('--dirconf', default=DIRCONF_DEFAULT, help="Configs folder (database settings from <dirconf>_secret)")
    parser.add_argument('--write-marker', nargs='+', metavar='FILEGROUP', default=None,
                        help="Test bucket 'a' only: write one marker point per filegroup, then check")
    args = parser.parse_args()
    if args.write_marker and args.bucket != 'a':
        parser.error("--write-marker only writes to the test bucket 'a'")
    if args.year != 'all' and not args.year.rstrip('-').isdigit():
        parser.error("-y: give a year, 'YYYY-' or 'all'")
    if args.month and not args.year.isdigit():
        parser.error("-m needs one year")
    if args.write_marker and not args.year.isdigit():
        parser.error("--write-marker needs one year (the marker is written in the middle of the range)")

    site = args.site.upper()
    dirconf = Path(args.dirconf)
    start, stop = _range(args.year, args.month)
    site_filter = site if args.bucket == 'a' else None
    conf = read_configfile(config_file=Path(f"{args.dirconf}_secret") / 'dbconf.yaml')
    with InfluxDBClient(url=conf['url'], token=conf['token'], org=conf['org'], timeout=600_000) as client:
        if args.write_marker:
            mid = int((start + (stop - start) / 2).timestamp())
            lines = [f"{MARKER},filegroup={fg},site={site} marker=1 {mid}" for fg in args.write_marker]
            client.write_api(write_options=SYNCHRONOUS).write(bucket=args.bucket, record=lines, write_precision='s')
            print(f"Marker written to bucket {args.bucket} at {dt.datetime.fromtimestamp(mid, _UTC):%Y-%m-%d %H:%M} UTC "
                  f"for {', '.join(args.write_marker)}")

        q = client.query_api()
        # One row per series: count, first and last time
        counts = q.query(_flux(args.bucket, start, stop, site_filter, '  |> count()'))
        firsts = q.query(_flux(args.bucket, start, stop, site_filter, '  |> first()'))
        lasts = q.query(_flux(args.bucket, start, stop, site_filter, '  |> last()'))

    def key(r):
        return r.values.get('site', '-'), r.values.get('filegroup', '-')

    per_fg, per_ft = {}, {}
    for t in counts:
        for r in t.records:
            d = per_fg.setdefault(key(r), dict(series=0, points=0, first=None, last=None, marker=False))
            if r.get_measurement() == MARKER:
                d['marker'] = True
                continue
            d['series'] += 1
            d['points'] += int(r.get_value())
            ft = per_ft.setdefault((r.values.get('filegroup', '-'), r.values.get('config_filetype', '-')),
                                   dict(series=0, points=0))
            ft['series'] += 1
            ft['points'] += int(r.get_value())
    for tables, k, pick in ((firsts, 'first', min), (lasts, 'last', max)):
        for t in tables:
            for r in t.records:
                if r.get_measurement() == MARKER:
                    continue
                d = per_fg.get(key(r))
                if d is not None:
                    d[k] = r.get_time() if d[k] is None else pick(d[k], r.get_time())

    period = f"{args.year}-{args.month:02d}" if args.month else args.year
    shown = f"site {site}" if site_filter else "all data (any site tag)"
    print(f"\nBucket {args.bucket}, {shown}, {period} ({start:%Y-%m-%d %H:%M} .. {stop:%Y-%m-%d %H:%M} UTC, stop excluded)")
    if not per_fg:
        print("  no data")
        return
    print(f"  {'site':<8}{'filegroup':<22}{'series':>8}{'points':>12}  {'first (UTC)':<17}  {'last (UTC)':<17}  "
          f"{'marker':<8}replace deletes it")
    for (s, fg) in sorted(per_fg):
        d = per_fg[(s, fg)]
        deletes = 'yes' if s == site and fg != '-' else 'NO (other or no site/filegroup tag)'
        print(f"  {s:<8}{fg:<22}{d['series']:>8}{d['points']:>12}  {_fmt(d['first']):<17}  {_fmt(d['last']):<17}  "
              f"{'present' if d['marker'] else 'gone':<8}{deletes}")

    known = _config_filetypes(dirconf, site)
    print(f"\n  {'filegroup':<22}{'config_filetype':<56}{'series':>8}{'points':>12}  in configs")
    for (fg, ft) in sorted(per_ft):
        d = per_ft[(fg, ft)]
        print(f"  {fg:<22}{ft:<56}{d['series']:>8}{d['points']:>12}  {'yes' if ft in known else 'NO (old upload)'}")


if __name__ == '__main__':
    try:
        main()
    except Exception as e:
        print(f"ERROR: {type(e).__name__}: {e}", file=sys.stderr)
        sys.exit(1)
