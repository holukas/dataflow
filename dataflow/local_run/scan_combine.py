"""Combined output of a scan (local_run/scan_files_vars.py): the reports of all its jobs in one folder

A scan runs one dataflow dry run (job) per site, filegroup and year. All jobs of one call
write into one folder, each job into its own subfolder; this module writes the combined
reports and the page of the call into the call folder:

    <out_dataflow>/runs/<site>/<datatype>/DF-<date-time>_<years>_<mode>/   ('all' for several sites)
        <filegroup>_<year>/                   one job: log, reports, page
        0-0_<scan id>.log                     the console lines (INFO and higher) of all jobs
        0-1_<scan id>_report.html             one page for the whole scan
        0-2_<scan id>_jobs.csv                one row per job: exit code, counts, link to its page
        1-0, 1-3, 1-4, 2-0, 4-0, 4-1          the rows of all jobs, with site, filegroup, year
        1-1_<scan id>_filescanner_filetypes   one row per filetype, files of all years added up
        1-2_<scan id>_..._not_defined         one row per name pattern, all years added up
        3-1_<scan id>_..._coverage            one row per variable and filetype, all years added
                                              up, the status from the sums (e.g. a variable found
                                              in 2025 only is 'in some files')
        3-2_<scan id>_units_missing           one row per unit, from 3-1

Report 3-0 (every variable of every file) is not combined (it can be very large), it is in
the run folder of each job.
"""
import os
import re
from pathlib import Path

import pandas as pd

from ..common import unitsreport
from .report_html import build_report, _LOG_LINE

JOB_COLS = ['site', 'datatype', 'filegroup', 'year']
FILETYPES_COLS = ['site', 'datatype', 'filegroup', 'filetype', 'status', 'n_files', 'years_with_files', 'priority',
                  'filetype_id', 'filetype_dateparser', 'valid_from', 'valid_to', 'n_vars']
NO_FT_COLS = ['site', 'datatype', 'filegroup', 'name_pattern', 'n_files', 'years', 'reason', 'first_mtime',
              'last_mtime', 'folders', 'example_file']
COVERAGE_COLS = ['site', 'datatype', 'filegroup', 'config_filetype', 'raw_varname', 'status', 'in_config',
                 'years_found', 'field', 'measurement', 'units_config', 'units_header', 'units_lookup',
                 'units_source', 'units_missing', 'units_note', 'n_files_read', 'n_files_found',
                 'n_files_with_data', 'n_values', 'first_date', 'last_date', 'first_file', 'last_file']
NOT_DEFINED = '-not-defined-'

# Reports that are combined by adding the rows of all jobs
_STACKED = [('1-0', 'filescanner'), ('1-3', 'filescanner_skipped'), ('1-4', 'filescanner_unreadable'),
            ('2-0', 'filedata_details'), ('4-0', 'failed_files'), ('4-1', 'db_check')]


def _job_report(res: dict, prefix: str) -> pd.DataFrame:
    """Report of one job with the job columns in front (str values, '' for missing)"""
    folder = res.get('run_folder')
    files = sorted(Path(folder).glob(f"{prefix}_*.csv")) if folder else []
    if not files:
        return pd.DataFrame()
    try:
        df = pd.read_csv(files[0], dtype=str, keep_default_na=False)
    except pd.errors.EmptyDataError:
        return pd.DataFrame()
    df = df.drop(columns=[c for c in JOB_COLS if c in df.columns])
    for i, c in enumerate(JOB_COLS):
        df.insert(i, c, '' if res.get(c) is None else str(res.get(c)))
    return df


def _stack(results: list, prefix: str) -> pd.DataFrame:
    frames = [f for f in (_job_report(r, prefix) for r in results) if not f.empty]
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def _join(values, sep='; ', n_max=None) -> str:
    v = sorted({x for s in values for x in str(s).split(sep) if x})
    if n_max and len(v) > n_max:
        return sep.join(v[:n_max]) + f"{sep}... ({len(v)})"
    return sep.join(v)


def _num(df: pd.DataFrame, cols) -> pd.DataFrame:
    for c in cols:
        df[c] = pd.to_numeric(df[c], errors='coerce').fillna(0).astype(int)
    return df


def combine_filetypes(df: pd.DataFrame) -> pd.DataFrame:
    """One row per filetype, files of all years added up; years_with_files lists the years"""
    if df.empty:
        return pd.DataFrame(columns=FILETYPES_COLS)
    df = _num(df.copy(), ['n_files'])
    rows = []
    for key, g in df.groupby(['site', 'datatype', 'filegroup', 'filetype'], sort=False):
        n = int(g['n_files'].sum())
        statuses = set(g['status'])
        status = ('ok' if n else 'ignored' if 'ignored' in statuses else 'no files' if 'no files' in statuses
                  else 'not valid in period')
        first = g.iloc[0]
        rows.append(dict(zip(['site', 'datatype', 'filegroup', 'filetype'], key), status=status, n_files=n,
                         years_with_files=', '.join(sorted(g.loc[g['n_files'] > 0, 'year'])),
                         priority=first['priority'], filetype_id=first['filetype_id'],
                         filetype_dateparser=first['filetype_dateparser'], valid_from=first['valid_from'],
                         valid_to=first['valid_to'], n_vars=first['n_vars']))
    return pd.DataFrame(rows, columns=FILETYPES_COLS)


def combine_no_filetype(df: pd.DataFrame) -> pd.DataFrame:
    """One row per name pattern of files without filetype, all years added up"""
    if df.empty:
        return pd.DataFrame(columns=NO_FT_COLS)
    df = _num(df.copy(), ['n_files'])
    out = df.groupby(['site', 'datatype', 'filegroup', 'name_pattern'], sort=False).agg(
        n_files=('n_files', 'sum'),
        years=('year', lambda s: ', '.join(sorted(set(s)))),
        reason=('reason', lambda s: _join(s, sep=' | ', n_max=3)),
        first_mtime=('first_mtime', 'min'),
        last_mtime=('last_mtime', 'max'),
        folders=('folders', lambda s: _join(s, n_max=3)),
        example_file=('example_file', 'last')).reset_index()
    return out.sort_values(['site', 'filegroup', 'n_files'], ascending=[True, True, False])[NO_FT_COLS]


def _status(in_config: bool, n_read: int, n_found: int, n_data: int) -> str:
    """The same rule as main.coverage_table"""
    if not in_config:
        return 'not in config'
    if not n_found:
        return 'not in files'
    if not n_data:
        return 'no data'
    return 'in some files' if n_found < n_read else 'ok'


def combine_coverage(df: pd.DataFrame) -> pd.DataFrame:
    """One row per variable and filetype, all years added up, status from the sums"""
    if df.empty:
        return pd.DataFrame(columns=COVERAGE_COLS)
    df = _num(df.copy(), ['n_files_read', 'n_files_found', 'n_files_with_data', 'n_values'])
    for c in ('first_date', 'last_date'):
        df[c] = pd.to_datetime(df[c], utc=True, errors='coerce')
    # Files read per filetype (also in years in which the variable is not found)
    reads = df.drop_duplicates(['site', 'datatype', 'filegroup', 'config_filetype', 'year'])
    n_read = reads.groupby(['site', 'datatype', 'filegroup', 'config_filetype'])['n_files_read'].sum()
    rows = []
    keys = ['site', 'datatype', 'filegroup', 'config_filetype', 'raw_varname']
    for key, g in df.groupby(keys, sort=False):
        first = g.iloc[0]
        in_config = (g['in_config'] == 'True').any()
        n_r = int(n_read.get(key[:4], 0))
        n_found, n_data = int(g['n_files_found'].sum()), int(g['n_files_with_data'].sum())
        found = g.loc[g['n_files_found'] > 0]
        rows.append(dict(zip(keys, key), status=_status(in_config, n_r, n_found, n_data), in_config=in_config,
                         years_found=', '.join(sorted(found['year'])),
                         field=first['field'], measurement=first['measurement'],
                         units_config=first['units_config'], units_header=_join(g['units_header']),
                         units_lookup=_join(g['units_lookup']),
                         units_source=next((v for v in g['units_source'] if v), ''),
                         units_missing=_join(g['units_missing']),
                         units_note=next((v for v in g['units_note'] if v), ''),
                         n_files_read=n_r, n_files_found=n_found, n_files_with_data=n_data,
                         n_values=int(g['n_values'].sum()),
                         first_date=g['first_date'].min(), last_date=g['last_date'].max(),
                         first_file=min((v for v in g['first_file'] if v), default=''),
                         last_file=max((v for v in g['last_file'] if v), default='')))
    return pd.DataFrame(rows, columns=COVERAGE_COLS)


def units_per_unit(coverage: pd.DataFrame) -> pd.DataFrame:
    """Report 3-2 (one row per unit not in units.yaml) from the combined report 3-1"""
    if coverage.empty or 'units_missing' not in coverage:
        return pd.DataFrame()
    df = coverage.loc[coverage['units_missing'] != ''].copy()
    if df.empty:
        return pd.DataFrame()
    df['unit'] = df['units_missing'].str.split('; ')
    df = df.explode('unit').rename(columns={'config_filetype': 'filetype', 'units_source': 'source',
                                            'n_files_with_data': 'n_files', 'last_file': 'example_file'})
    return unitsreport.per_unit_table(df[unitsreport.VAR_COLS])


def _combined_log(results: list, path: Path) -> None:
    """Console lines (INFO and higher) of all job logs, each message with the job in front"""
    lines = []
    for r in results:
        tag = f"[{r['site']} {r['filegroup']}{' ' + str(r['year']) if r.get('year') else ''}] "
        if r.get('error'):
            lines.append(f"0000-00-00 00:00:00,000 ERROR   {tag}{r['error']}")
        logs = sorted(Path(r['run_folder']).glob('0-0_*.log')) if r.get('run_folder') else []
        if not logs:
            continue
        keep = False
        for line in logs[0].read_text(encoding='utf-8', errors='replace').splitlines():
            m = _LOG_LINE.match(line)
            if m:
                keep = m[2] != 'DEBUG'
                if keep:
                    head = line[:len(line) - len(m[3])]
                    lines.append(head + tag + m[3])
            elif keep:
                lines.append(line)  # Continuation of a kept record (e.g. a traceback)
    path.write_text('\n'.join(lines) + '\n', encoding='utf-8')


def write_scan(results: list, folder: Path, files_only: bool, mode: str) -> Path:
    """Write the combined reports and the page of a call into its folder (the folder name is the
    id of the call, DF-<date-time>_<years>_<mode>), returns the folder"""
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    scan_id = folder.name
    sites = sorted({r['site'] for r in results})
    datatypes = sorted({r['datatype'] for r in results})
    years = sorted({int(r['year']) for r in results if r.get('year')})
    span = 'ALL' if not years else (str(years[0]) if len(years) == 1 else f"{years[0]}-{years[-1]}")
    stamp = scan_id[3:18] if scan_id.startswith('DF-') else ''

    # Jobs, with the relative link to the page of each job
    jobs = []
    for r in results:
        stacked = _job_report(r, '1-0')
        n_files = len(stacked)
        n_no_ft = int((stacked['config_filetype'] == NOT_DEFINED).sum()) if n_files else 0
        page = r.get('report') or ''
        jobs.append(dict(site=r['site'], datatype=r['datatype'], filegroup=r['filegroup'],
                         year='' if r.get('year') is None else r['year'],
                         report=os.path.relpath(page, folder).replace('\\', '/') if page else '',
                         exit_code=r['exit_code'], n_files=n_files, n_files_without_filetype=n_no_ft,
                         error=r.get('error', ''), run_folder=r.get('run_folder', '')))
    pd.DataFrame(jobs).to_csv(folder / f"0-2_{scan_id}_jobs.csv", index=False)

    for prefix, name in _STACKED:
        df = _stack(results, prefix)
        if not df.empty:
            df.to_csv(folder / f"{prefix}_{scan_id}_{name}.csv", index=False)
    combine_filetypes(_stack(results, '1-1')).to_csv(folder / f"1-1_{scan_id}_filescanner_filetypes.csv", index=False)
    combine_no_filetype(_stack(results, '1-2')).to_csv(
        folder / f"1-2_{scan_id}_filescanner_filetype_not_defined.csv", index=False)
    if not files_only:
        coverage = combine_coverage(_stack(results, '3-1'))
        coverage.to_csv(folder / f"3-1_{scan_id}_varscanner_vars_coverage.csv", index=False)
        units = units_per_unit(coverage)
        if not units.empty:
            units.to_csv(folder / f"3-2_{scan_id}_units_missing.csv", index=False)
    _combined_log(results, folder / f"0-0_{scan_id}.log")

    codes = [r['exit_code'] for r in results if r['exit_code'] is not None]
    worst = max(codes, default=0)
    started = stamp[:8] + ' ' + stamp[9:11] + ':' + stamp[11:13] + ':' + stamp[13:15] if len(stamp) >= 15 else stamp
    build_report(folder, info_extra=dict(
        title=f"{' · '.join(sites) if len(sites) <= 3 else f'{len(sites)} sites'} · "
              f"{', '.join(datatypes)} · {len(results)} {'job' if len(results) == 1 else 'jobs'}",
        run_id=scan_id, folder=str(folder), scan_only=files_only, period=span, mode=mode,
        started=started, version='', source='', bucket='', limits='', done='', configs='',
        exit_code=worst, exit_text={0: 'ok', 1: 'a job could not run', 2: 'files failed'}.get(worst, '?')),
        omit=('variables',))
    return folder
