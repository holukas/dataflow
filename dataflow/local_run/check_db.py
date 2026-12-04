"""What is in the database for a site and a time range: series and points per filegroup (Flux, read only)

For checking uploads, e.g. that --replace deleted before it uploaded. Reads the database
settings from <dirconf>_secret/dbconf.yaml, like dataflow. Per filegroup tag of the site:
number of series (measurement + tags + field), number of points, first and last time (UTC).

    uv run python -m dataflow.local_run.check_db ch-aws --bucket a -y 2026 -m 3
    uv run python -m dataflow.local_run.check_db ch-aws --bucket ch-aws_raw -y 2026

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

from ..filetypereader.funcs import read_configfile

DIRCONF_DEFAULT = r'F:\dev\poet\configs'
MARKER = '_deletetest'


def _range(year: int, month: int = None) -> tuple[dt.datetime, dt.datetime]:
    """[start, stop) of a year or month in UTC (Flux range: stop is exclusive)"""
    utc = dt.timezone.utc
    if month:
        return (dt.datetime(year, month, 1, tzinfo=utc),
                dt.datetime(year + (month == 12), month % 12 + 1, 1, tzinfo=utc))
    return dt.datetime(year, 1, 1, tzinfo=utc), dt.datetime(year + 1, 1, 1, tzinfo=utc)


def _flux(bucket: str, start: dt.datetime, stop: dt.datetime, site: str, tail: str) -> str:
    return (f'from(bucket: "{bucket}")\n'
            f'  |> range(start: {start:%Y-%m-%dT%H:%M:%SZ}, stop: {stop:%Y-%m-%dT%H:%M:%SZ})\n'
            f'  |> filter(fn: (r) => r.site == "{site}")\n'
            f'{tail}')


def main():
    parser = argparse.ArgumentParser(description="Series and points per filegroup of a site in the database (read only)")
    parser.add_argument('site', help="Site, e.g. ch-aws")
    parser.add_argument('--bucket', default='a', help="Bucket, e.g. a (test bucket) or ch-aws_raw")
    parser.add_argument('-y', '--year', type=int, required=True)
    parser.add_argument('-m', '--month', type=int, default=None)
    parser.add_argument('--dirconf', default=DIRCONF_DEFAULT, help="Configs folder (database settings from <dirconf>_secret)")
    parser.add_argument('--write-marker', nargs='+', metavar='FILEGROUP', default=None,
                        help="Test bucket 'a' only: write one marker point per filegroup, then check")
    args = parser.parse_args()
    if args.write_marker and args.bucket != 'a':
        parser.error("--write-marker only writes to the test bucket 'a'")

    site = args.site.upper()
    start, stop = _range(args.year, args.month)
    conf = read_configfile(config_file=Path(f"{args.dirconf}_secret") / 'dbconf.yaml')
    with InfluxDBClient(url=conf['url'], token=conf['token'], org=conf['org'], timeout=300_000) as client:
        if args.write_marker:
            mid = int((start + (stop - start) / 2).timestamp())
            lines = [f"{MARKER},filegroup={fg},site={site} marker=1 {mid}" for fg in args.write_marker]
            client.write_api(write_options=SYNCHRONOUS).write(bucket=args.bucket, record=lines, write_precision='s')
            print(f"Marker written to bucket {args.bucket} at {dt.datetime.fromtimestamp(mid, dt.timezone.utc):%Y-%m-%d %H:%M} UTC "
                  f"for {', '.join(args.write_marker)}")

        q = client.query_api()
        # One row per series: count, first and last time
        counts = q.query(_flux(args.bucket, start, stop, site, '  |> count()'))
        firsts = q.query(_flux(args.bucket, start, stop, site, '  |> first()'))
        lasts = q.query(_flux(args.bucket, start, stop, site, '  |> last()'))

    per_fg = {}
    for t in counts:
        for r in t.records:
            fg = r.values.get('filegroup', '-')
            d = per_fg.setdefault(fg, dict(series=0, points=0, first=None, last=None, marker=False))
            if r.get_measurement() == MARKER:
                d['marker'] = True
                continue
            d['series'] += 1
            d['points'] += int(r.get_value())
    for tables, key, pick in ((firsts, 'first', min), (lasts, 'last', max)):
        for t in tables:
            for r in t.records:
                if r.get_measurement() == MARKER:
                    continue
                d = per_fg.get(r.values.get('filegroup', '-'))
                if d is not None:
                    d[key] = r.get_time() if d[key] is None else pick(d[key], r.get_time())

    period = f"{args.year}-{args.month:02d}" if args.month else str(args.year)
    print(f"\nBucket {args.bucket}, site {site}, {period} ({start:%Y-%m-%d %H:%M} .. {stop:%Y-%m-%d %H:%M} UTC, stop excluded)")
    if not per_fg:
        print("  no data")
        return
    print(f"  {'filegroup':<22}{'series':>8}{'points':>12}  {'first (UTC)':<17}  {'last (UTC)':<17}  marker")
    for fg in sorted(per_fg):
        d = per_fg[fg]
        first = f"{d['first']:%Y-%m-%d %H:%M}" if d['first'] else '-'
        last = f"{d['last']:%Y-%m-%d %H:%M}" if d['last'] else '-'
        print(f"  {fg:<22}{d['series']:>8}{d['points']:>12}  {first:<17}  {last:<17}  "
              f"{'present' if d['marker'] else 'gone'}")


if __name__ == '__main__':
    try:
        main()
    except Exception as e:
        print(f"ERROR: {type(e).__name__}: {e}", file=sys.stderr)
        sys.exit(1)
