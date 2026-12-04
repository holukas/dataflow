"""Check after an upload that the database holds every point of the run (report 4-1)

The write callbacks only say that the database accepted each write request. This check asks
the database itself: for every series the run wrote (measurement + tags + field), the number
of points between the first and last timestamp of the run must be at least the number of
different timestamps written for that series.

'At least', not 'equal': the database can hold more points of the same series in that time
range from earlier uploads (e.g. a gap in the files that an older upload filled). After a
--replace of the range the numbers are equal. A lost point can only be hidden by such an
older point of the same series.
"""
import datetime as dt
import json

import numpy as np
import pandas as pd

DB_CHECK_COLS = ['bucket', 'measurement', 'field', 'raw_varname', 'config_filetype', 'units', 'freq',
                 'points_sent', 'points_in_db', 'missing', 'first_utc', 'last_utc', 'tags']

# Columns of a Flux record that are not tags
_FLUX_META = {'result', 'table', '_start', '_stop', '_time', '_value', '_measurement', '_field'}


def _unescape_split(s: str, sep: str, specials: str) -> list[str]:
    """Split at 'sep' that is not escaped, and unescape like the database does: a backslash
    before a character in 'specials' is removed, other backslashes stay"""
    parts, cur, i = [], [], 0
    while i < len(s):
        c = s[i]
        if c == '\\' and i + 1 < len(s) and s[i + 1] in specials:
            cur.append(s[i + 1])
            i += 2
            continue
        if c == sep:
            parts.append(''.join(cur))
            cur = []
        else:
            cur.append(c)
        i += 1
    parts.append(''.join(cur))
    return parts


def parse_series_head(head: str) -> tuple:
    """(measurement, field, tags) of a line protocol head 'measurement,tag=value,... field',
    with the values the database stores (unescaped). tags: sorted tuple of (key, value)"""
    # The first unescaped space separates measurement and tags from the field key
    i, n = 0, len(head)
    while i < n:
        if head[i] == '\\':
            i += 2
            continue
        if head[i] == ' ':
            break
        i += 1
    series, field = head[:i], head[i + 1:]
    raw = _split_raw(series)
    measurement = _unescape_split(raw[0], '\0', ', ')[0]
    tags = []
    for p in raw[1:]:
        kv = _unescape_split(p, '=', ',= ')
        tags.append((kv[0], '='.join(kv[1:])))
    field = _unescape_split(field, '\0', ',= ')[0]
    return measurement, field, tuple(sorted(tags))


def _split_raw(s: str) -> list[str]:
    """Split at unescaped commas, keep the escapes (they are removed per key and value)"""
    parts, start, i = [], 0, 0
    while i < len(s):
        if s[i] == '\\':
            i += 2
            continue
        if s[i] == ',':
            parts.append(s[start:i])
            start = i + 1
        i += 1
    parts.append(s[start:])
    return parts


def _seconds(index: pd.Index) -> np.ndarray:
    """Timestamps in seconds like _line_protocol writes them (UTC if without time zone)"""
    ts = index if isinstance(index, pd.DatetimeIndex) else pd.to_datetime(index, unit='s')
    if ts.tzinfo is None:
        ts = ts.tz_localize('UTC')
    return (ts.as_unit('ns').asi8 / 1e9).astype(np.int64)


class SentSeries:
    """Timestamps written per bucket and series during a run"""

    def __init__(self):
        self._data = {}  # (bucket, head) -> list of int64 arrays (seconds)

    def __len__(self):
        return len(self._data)

    def add(self, bucket: str, lines: list[str], index: pd.Index, per_row_tags: bool) -> None:
        """Remember the series and timestamps of the lines of one variable

        per_row_tags: a tag changes between rows (e.g. gain from a rawfunc), then each line
        is split; else all lines have the head of the first line.
        """
        if not lines:
            return
        if not per_row_tags and len(lines) == len(index):
            head = lines[0].rsplit(' ', 1)[0].rsplit('=', 1)[0]
            self._data.setdefault((bucket, head), []).append(_seconds(index))
            return
        heads, secs = {}, []
        for line in lines:
            rest, t = line.rsplit(' ', 1)
            heads.setdefault(rest.rsplit('=', 1)[0], []).append(int(t))
        for head, ts in heads.items():
            self._data.setdefault((bucket, head), []).append(np.asarray(ts, dtype=np.int64))

    def expected(self) -> dict:
        """(bucket, measurement, field, tags) -> sorted unique timestamps (seconds)"""
        grouped = {}
        for (bucket, head), arrays in self._data.items():
            measurement, field, tags = parse_series_head(head)
            grouped.setdefault((bucket, measurement, field, tags), []).extend(arrays)
        return {k: np.unique(np.concatenate(v)) for k, v in grouped.items()}


def _flux_str(s: str) -> str:
    return json.dumps(s)  # Double quotes, backslash escapes: valid Flux string literal


def _flux(bucket: str, start: int, stop: int, site_fg: set) -> str:
    """Points per series between start and stop (seconds, stop excluded), only the series of
    the site and filegroup tags of the run"""
    utc = dt.timezone.utc
    t0 = dt.datetime.fromtimestamp(start, utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    t1 = dt.datetime.fromtimestamp(stop, utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    flt = ''
    if site_fg and all(s is not None and f is not None for s, f in site_fg):
        cond = ' or '.join(f'(r.site == {_flux_str(s)} and r.filegroup == {_flux_str(f)})'
                           for s, f in sorted(site_fg))
        flt = f'  |> filter(fn: (r) => {cond})\n'
    return (f'from(bucket: {_flux_str(bucket)})\n'
            f'  |> range(start: {t0}, stop: {t1})\n'
            f'{flt}'
            f'  |> count()')


def check(client, sent: SentSeries) -> tuple[pd.DataFrame, dict]:
    """Count the points of every sent series in the database

    Returns the report (one row per series, DB_CHECK_COLS) and the totals: series, points
    (sent, different timestamps), series_missing, points_missing.
    """
    expected = sent.expected()
    rows = []
    q = client.query_api()
    for bucket in sorted({k[0] for k in expected}):
        keys = [k for k in expected if k[0] == bucket]
        start = min(int(expected[k][0]) for k in keys)
        stop = max(int(expected[k][-1]) for k in keys) + 1
        site_fg = {(dict(k[3]).get('site'), dict(k[3]).get('filegroup')) for k in keys}
        in_db = {}
        for table in q.query(_flux(bucket, start, stop, site_fg)):
            for r in table.records:
                tags = tuple(sorted((k, v) for k, v in r.values.items()
                                    if k not in _FLUX_META and v is not None))
                key = (bucket, r.get_measurement(), r.get_field(), tags)
                in_db[key] = in_db.get(key, 0) + int(r.get_value())
        for k in keys:
            ts = expected[k]
            tags = dict(k[3])
            n_db = in_db.get(k, 0)
            rows.append(dict(bucket=bucket, measurement=k[1], field=k[2], raw_varname=tags.get('raw_varname', ''),
                             config_filetype=tags.get('config_filetype', ''), units=tags.get('units', ''),
                             freq=tags.get('freq', ''), points_sent=len(ts), points_in_db=n_db,
                             missing=max(len(ts) - n_db, 0),
                             first_utc=dt.datetime.fromtimestamp(int(ts[0]), dt.timezone.utc).strftime('%Y-%m-%d %H:%M:%S'),
                             last_utc=dt.datetime.fromtimestamp(int(ts[-1]), dt.timezone.utc).strftime('%Y-%m-%d %H:%M:%S'),
                             tags=','.join(f'{a}={b}' for a, b in k[3])))
    df = pd.DataFrame(rows, columns=DB_CHECK_COLS).sort_values(['missing', 'measurement', 'field'],
                                                                ascending=[False, True, True])
    totals = dict(series=len(df), points=int(df['points_sent'].sum()) if len(df) else 0,
                  series_missing=int((df['missing'] > 0).sum()) if len(df) else 0,
                  points_missing=int(df['missing'].sum()) if len(df) else 0)
    return df, totals
