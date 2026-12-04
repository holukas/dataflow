"""Dry runs: which files have a filetype, which do not, and which variables are not in the configs

For each job (site, datatype, filegroup) one dataflow dry run (ingest=False: nothing is
written to the database, dbconf.yaml is not read):

1. Scan the source folder and assign a filetype to each file. With --files-only this is
   all (fast): the first step, to see which files need a new filetype config.
2. Read the files with a filetype and check each variable against 'data_vars' of its
   filetype. Without --files-only, in the same run; or later as a second run.
The time resolution of the files is not detected (detect_freq=False, faster), report 2-0
shows '-skipped-' and the 'freq' column has the value of the config.

Output: one folder per call, with one folder per job (filegroup and year) inside it:
    <out_dataflow from dirs.yaml>/runs/<site>/<datatype>/DF-<date-time>_<years>_<mode>/
        0-1_*_report.html             start here: one page for all jobs, links to each job
        0-0, 0-2 jobs, 1-0 ... 3-2    the reports of all jobs combined (local_run/scan_combine.py)
        <filegroup>_<year>/           one job: its log, reports and page, for example:
        0-0_*.log                     log file with all details
        1-0_*_filescanner.csv         every found file with its filetype (or -not-defined-)
        1-2_*_..._not_defined.csv     files without filetype, one row per name pattern
                                      (digits as #), to write a 'filetype_id'
        1-1_*_..._filetypes.csv       every filetype of the config with its number of files
        3-1_*_..._coverage.csv        every variable of the config and of the files, per
                                      filetype: not in config, not in files, no data, units
                                      not in units.yaml (not with --files-only)
        2-0, 3-0, ...                 the other reports of a dataflow run
        0-1_*_report.html             one page with all of the above, to navigate and copy
                                      (local_run/report_html.py)
mode: files-only or dry-run (the same layout is meant for full uploads later: upload).
In the combined reports, 1-1, 1-2, 3-1 and 3-2 are added up over all years (e.g. a variable
found only in 2025 is 'in some files'); 0-0, 1-0, 1-3, 1-4, 2-0, 4-0 are the rows of all jobs.
With several sites, the call folder is under runs/all/ and the job folders are named
<site>_<filegroup>_<year>.

Usage (from the repo root):
    uv run python -m dataflow.local_run.scan_files_vars ch-aws raw 10_meteo -y 2026
    uv run python -m dataflow.local_run.scan_files_vars ch-aws raw --all-filegroups -y 2020- -p 6
    uv run python -m dataflow.local_run.scan_files_vars ch-aws raw 10_meteo -y all --files-only -p 6
    uv run python -m dataflow.local_run.scan_files_vars ch-dav raw --all-filegroups -y 2026 -m 11
    uv run python -m dataflow.local_run.scan_files_vars all raw --all-filegroups --files-only -p 4
    uv run python -m dataflow.local_run.scan_files_vars ch-ls2 processed 20_ec_fluxes -y 2026

'all' (raw only) means every site folder in <dirconf>/filegroups/raw that is also a site
in dirs.yaml. --all-filegroups means every filegroup folder of the site in the configs.
Only the first 50 data rows of each file are read (--nrows): enough to find the columns of a
file. Columns without data in these rows are still listed in report 3-1 (with 0 values), and
counts and dates in the reports are for these rows only. Limit the files with -y/-m
(year/month folder) or -n (newest files of the job, by file mtime).

Years: -y takes one or more years and ranges (-y 2026, -y 2018 2020, -y 2015-2026), an open
range (-y 2020-: every year folder on the server from 2020 on) or 'all' (every year folder).
Each filegroup and year is one job (one run folder, one HTML page), so -p runs years in
parallel; -p 4 to 8 is useful, more mostly waits for the network share. Years without a
folder are skipped (listed on the console).
Without -y the whole filegroup folder is one job.

Exit code: the highest exit code of all jobs (0 ok, 1 a job could not run or crashed,
2 files failed, see dataflow.main). Job results and errors are on the console.
"""
import argparse
import datetime as dt
import multiprocessing
import sys
from pathlib import Path

import pandas as pd

from ..common import logger
from ..filetypereader.funcs import read_configfile
from ..main import DataFlow, RunError, EXIT_CANNOT_RUN, EXIT_OK, BATCH_SIZE_DEFAULT
from .report_html import build_report
from .scan_combine import write_scan
from .batch_db import bucket_of, plan_deletes, prepare_upload, DELETE_COLS

DIRCONF_DEFAULT = r'F:\dev\poet\configs'
NOT_DEFINED = '-not-defined-'


def find_jobs(dirconf: Path, conf_dirs: dict, site: str, datatype: str,
              filegroups: list, all_filegroups: bool) -> list[tuple[str, str]]:
    """(site, filegroup) pairs to scan"""
    root = dirconf / 'filegroups' / datatype
    if site == 'all':
        # Folders that are not sites in dirs.yaml (e.g. raw/NOTES) are left out
        sites = [p.name for p in sorted(root.iterdir()) if p.is_dir() and p.name in conf_dirs]
    else:
        sites = [site]

    jobs = []
    for s in sites:
        if all_filegroups:
            # Filetypes of raw data are per site, of processed data shared across sites
            folder = root / s if datatype == 'raw' else root
            fgs = [p.name for p in sorted(folder.iterdir()) if p.is_dir()] if folder.is_dir() else []
            if not fgs:
                print(f"WARNING: no filegroup folders in {folder}")
        else:
            fgs = filegroups
        jobs += [(s, fg) for fg in fgs]
    return jobs


def run_job(job: dict) -> dict:
    """One dataflow run (dry run or upload), returns its exit code and run folder (also as target of a
    process pool)"""
    logger.prepare_console_streams()
    res = dict(site=job['site'], datatype=job['datatype'], filegroup=job['filegroup'], year=job['year'],
               exit_code=None, run_folder='', error='')
    try:
        dataflow = DataFlow(**job)
        res.update(exit_code=dataflow.exit_code, run_folder=str(dataflow.dir_out_run))
    except RunError as e:
        res.update(exit_code=EXIT_CANNOT_RUN, error=str(e))
    except Exception as e:  # Crash: report it and go on with the other jobs
        res.update(exit_code=EXIT_CANNOT_RUN, error=f"{type(e).__name__}: {e}")
    if res['error']:
        print(f"ERROR: {job['site']} {job['datatype']} {job['filegroup']}: {res['error']}", file=sys.stderr)
    return res


def _read_report(run_folder: str, pattern: str) -> pd.DataFrame:
    files = list(Path(run_folder).glob(pattern)) if run_folder else []
    try:
        return pd.read_csv(files[0], dtype=str, keep_default_na=False) if files else pd.DataFrame()
    except pd.errors.EmptyDataError:
        return pd.DataFrame()


def _job_line(res: dict, files_only: bool) -> None:
    """One console line per job, from its reports 1-0, 3-1 and 4-1"""
    tag = f"{res['site']} {res['filegroup']}" + (f" {res['year']}" if res.get('year') else "")
    if res['error']:
        print(f"  EXIT {res['exit_code']}  {tag}: {res['error']}")
        return
    files = _read_report(res['run_folder'], '1-0_*_filescanner.csv')
    cov = _read_report(res['run_folder'], '3-1_*_varscanner_vars_coverage.csv')
    n_files = len(files)
    n_no_ft = int((files['config_filetype'] == NOT_DEFINED).sum()) if n_files else 0
    n_new = int((cov['status'] == 'not in config').sum()) if not cov.empty else 0
    state = "ok    " if res['exit_code'] == EXIT_OK else f"EXIT {res['exit_code']}"
    # Uploads: database check (report 4-1)
    chk = _read_report(res['run_folder'], '4-1_*_db_check.csv')
    db = ""
    if not chk.empty:
        missing = int(pd.to_numeric(chk['missing']).sum())
        db = f", database: {'all points found' if not missing else f'{missing} points MISSING'}"
    print(f"  {state}  {tag}: {n_files} files, {n_no_ft} without filetype"
          + ("" if files_only else f", {n_new} vars not in config") + db)


def _print_details(folder: str, files_only: bool, n_max: int = 40) -> None:
    """Files without filetype and variables not in the config, from the reports 1-2 and 3-1 of a
    run folder or of the combined scan folder (which has site and filegroup columns)"""
    patterns = _read_report(folder, '1-2_*_filescanner_filetype_not_defined.csv')
    cov = _read_report(folder, '3-1_*_varscanner_vars_coverage.csv')
    where = lambda r: f"{r.site} {r.filegroup}  " if hasattr(r, 'filegroup') else ""
    print(f"\nFiles without filetype: {len(patterns)} name patterns")
    for r in patterns.head(n_max).itertuples():
        print(f"    {where(r)}{r.n_files:>5}x  {r.name_pattern}")
    if len(patterns) > n_max:
        print(f"    ... {len(patterns) - n_max} more, see report 1-2")
    if files_only:
        return
    nvars = cov.loc[cov['status'] == 'not in config'] if not cov.empty else cov
    n_units = int((cov['units_missing'] != '').sum()) if not cov.empty else 0
    print(f"Variables not in the config: {len(nvars)}")
    for r in nvars.head(n_max).itertuples():
        print(f"    {where(r)}{r.config_filetype}  {r.raw_varname} [{r.units_header}]  "
              f"{r.n_files_found} files ({r.n_files_with_data} with data)")
    if len(nvars) > n_max:
        print(f"    ... {len(nvars) - n_max} more, see report 3-1")
    print(f"Variables with units not in units.yaml: {n_units} (see report 3-2)")


def parse_years(values):
    '''None (no -y: whole filegroup folder); ('from', year) for the year folders on the server
    from a year on ('2020-'; 'all' is ('from', 0)); or a sorted list of years from e.g. ['2026'],
    ['2018', '2020'], ['2015-2026']'''
    if not values:
        return None
    if [v.lower() for v in values] == ['all']:
        return ('from', 0)
    if len(values) == 1 and values[0].endswith('-') and values[0][:-1].isdigit() and len(values[0]) == 5:
        return ('from', int(values[0][:-1]))
    years = set()
    for v in values:
        lo, _, hi = v.partition('-')
        if not (lo.isdigit() and len(lo) == 4 and (not hi or (hi.isdigit() and len(hi) == 4))):
            raise ValueError(f"-y: '{v}' is not a year (2026), a range (2015-2026), an open range (2020-) "
                             f"or 'all'")
        lo, hi = int(lo), int(hi or lo)
        if hi < lo:
            raise ValueError(f"-y: range '{v}' ends before it starts")
        years.update(range(lo, hi + 1))
    return sorted(years)


def source_folder(conf_dirs: dict, datatype: str, access: str, site: str, filegroup: str):
    '''Folder of a filegroup on the server, the same as DataFlow._set_source_dir (without year),
    None if dirs.yaml does not define it (DataFlow then stops with an error)'''
    base = conf_dirs.get(f"{datatype}_{access}")
    if not base or (access != 'local' and site not in conf_dirs):
        return None
    return Path(base) if access == 'local' else Path(base) / conf_dirs[site] / filegroup


def job_years(conf_dirs: dict, datatype: str, access: str, site: str, filegroup: str, years) -> list:
    '''(year, missing folder or None) for the jobs of one filegroup. years: see parse_years'''
    if years is None:
        return [(None, None)]
    folder = source_folder(conf_dirs, datatype, access, site, filegroup)
    if folder is None:
        # dirs.yaml does not define the folder: one job, DataFlow reports the error
        return [(y, None) for y in (years if isinstance(years, list) else [None])]
    if isinstance(years, tuple):
        # Year folders on the server from a year on
        try:
            found = sorted(int(p.name) for p in folder.iterdir()
                           if p.is_dir() and p.name.isdigit() and len(p.name) == 4 and int(p.name) >= years[1])
        except OSError:
            found = []
        if found:
            return [(y, None) for y in found]
        # No year folders: the whole folder is one job if 'all' (e.g. a flat folder), else none
        return [(None, None)] if years[1] == 0 else [(f"{years[1]}-", f"{folder}\\<year>")]
    return [(y, None if (folder / str(y)).is_dir() else str(folder / str(y))) for y in years]


def call_folder(runs_root: Path, jobs: list, mode_tag: str, stamp: str) -> Path:
    '''Folder of one call: <runs>/<site or 'all'>/<datatype>/DF-<date-time>_<years>_<mode>'''
    sites = {j['site'] for j in jobs}
    years = sorted({j['year'] for j in jobs if j['year']})
    span = 'ALL' if not years else (str(years[0]) if len(years) == 1 else f"{years[0]}-{years[-1]}")
    site = sites.pop() if len(sites) == 1 else 'all'
    return runs_root / site / jobs[0]['datatype'] / f"DF-{stamp}_{span}_{mode_tag}"


def job_folder_name(job: dict, with_site: bool = False) -> str:
    '''Folder of one job inside the call folder: <filegroup>_<year>[-<month>] ('ALL' without year)'''
    period = str(job['year']) if job['year'] else 'ALL'
    if job.get('month'):
        period += f"-{job['month']:02d}"
    return (f"{job['site']}_" if with_site else '') + f"{job['filegroup']}_{period}"


def main():
    parser = argparse.ArgumentParser(
        description="Dry runs (default) or uploads per filegroup and year: files with and without filetype, "
                    "variables that are not in the filetype configs",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter)
    parser.add_argument('site', help="Site, e.g. ch-dav, or 'all' (raw only): all sites in the configs")
    parser.add_argument('datatype', choices=['raw', 'processed'])
    parser.add_argument('filegroups', nargs='*', help="Filegroups, e.g. 10_meteo 11_meteo_hut")
    parser.add_argument('--all-filegroups', action='store_true',
                        help="All filegroup folders of the site in the configs")
    parser.add_argument('--files-only', action='store_true',
                        help="Only scan for files and their filetypes, read no file (fast)")
    parser.add_argument('--dirconf', default=DIRCONF_DEFAULT, help="Folder with the configs")
    parser.add_argument('--access', default='server', choices=['server', 'mount', 'local'])
    parser.add_argument('-y', '--year', nargs='+', default=None,
                        help="Years (subfolders of the filegroup): e.g. 2026, 2018 2020, 2015-2026, 2020- (from 2020 on), 'all' "
                             "(every year folder on the server). One job per filegroup and year")
    parser.add_argument('-m', '--month', type=int, default=None, help="Month (needs one --year)")
    parser.add_argument('-n', '--newestfiles', type=int, default=0,
                        help="Only the newest files per job (by file mtime), 0 means all files")
    parser.add_argument('-l', '--filelimit', type=int, default=0,
                        help="Stop the file scan after this many files, 0 means no limit")
    parser.add_argument('--nrows', type=int, default=None,
                        help="Data rows read (and uploaded) per file, 0 means all rows. Default: 50 for dry runs, "
                             "all for uploads. E.g. --test-upload --nrows 50 for a quick test upload. Not with "
                             "--upload --replace")
    parser.add_argument('--upload', action='store_true',
                        help="Upload to the bucket of the site (<site>_<datatype>): all rows, time resolution detected")
    parser.add_argument('--test-upload', action='store_true', help="Upload to the test bucket 'a'")
    parser.add_argument('--replace', action='store_true',
                        help="With --upload or --test-upload: before uploading, delete per filegroup the data of the "
                             "whole range of the call in the bucket (tags site and filegroup): all data without -y or "
                             "with -y all, from a year on with -y 2020-, else the years (UTC)")
    parser.add_argument('--yes', action='store_true', help="Upload without asking for confirmation")
    parser.add_argument('--batch-size', type=int, default=BATCH_SIZE_DEFAULT,
                        help="Uploads: points per write request to the database")
    parser.add_argument('-p', '--processes', type=int, default=1,
                        help="Jobs run at the same time (console lines of parallel jobs mix)")
    args = parser.parse_args()

    if not args.filegroups and not args.all_filegroups:
        parser.error("give filegroups or --all-filegroups")
    if args.filegroups and args.all_filegroups:
        parser.error("give filegroups or --all-filegroups, not both")
    if args.site == 'all' and args.datatype != 'raw':
        parser.error("site 'all' only works for raw data (processed configs are not per site)")
    try:
        years = parse_years(args.year)
    except ValueError as e:
        parser.error(str(e))
    if args.month and (not isinstance(years, list) or len(years) != 1):
        parser.error("--month needs exactly one --year")
    uploading = args.upload or args.test_upload
    if args.upload and args.test_upload:
        parser.error("give --upload or --test-upload, not both")
    if uploading and args.files_only:
        parser.error("--files-only reads no file, it cannot upload")
    if args.upload and args.replace and args.nrows:
        # Would delete whole years and upload only the first rows of each file
        parser.error("--upload --replace uploads all rows, --nrows only works without --replace "
                     "(or with --test-upload)")
    if args.replace and not uploading:
        parser.error("--replace needs --upload or --test-upload")

    logger.prepare_console_streams()
    dirconf = Path(args.dirconf)
    conf_dirs = read_configfile(config_file=dirconf / 'dirs.yaml')
    pairs = find_jobs(dirconf=dirconf, conf_dirs=conf_dirs, site=args.site, datatype=args.datatype,
                      filegroups=args.filegroups, all_filegroups=args.all_filegroups)
    if not pairs:
        print("ERROR: no jobs, check site, datatype and filegroups", file=sys.stderr)
        sys.exit(EXIT_CANNOT_RUN)

    # One job per filegroup and year; years without a folder are skipped
    jobs, skipped = [], []
    for s, fg in pairs:
        for y, missing in job_years(conf_dirs, args.datatype, args.access, s, fg, years):
            if missing:
                skipped.append(f"{s} {fg} {y}: no folder {missing}")
                continue
            jobs.append(dict(site=s, datatype=args.datatype, access=args.access, filegroup=fg, dirconf=str(dirconf),
                             year=y, month=args.month, filelimit=args.filelimit, newestfiles=args.newestfiles,
                             scan_only=args.files_only, ingest=uploading, testupload=args.test_upload,
                             # Dry runs: first rows only, no time resolution detection (faster). Uploads:
                             # all rows, detection, the same as a normal run (stable 'freq' tag)
                             nrows=(args.nrows if args.nrows is not None else (None if uploading else 50)) or None,
                             detect_freq=uploading, batch_size=args.batch_size))

    # Output: one folder for this call, one folder per job inside it
    #   <out_dataflow>/runs/<site>/<datatype>/DF-<date-time>_<years>_<mode>/<filegroup>_<year>/
    mode_tag = ('test-upload' if args.test_upload else 'upload' if args.upload
                else 'files-only' if args.files_only else 'dry-run') + ('-replace' if args.replace else '')
    folder = call_folder(Path(conf_dirs['out_dataflow']) / 'runs', jobs, mode_tag=mode_tag,
                         stamp=f"{dt.datetime.now():%Y%m%d-%H%M%S}") if jobs else None
    several_sites = len({j['site'] for j in jobs}) > 1
    for j in jobs:
        j['dir_out'] = str(folder / job_folder_name(j, with_site=several_sites))

    buckets = sorted({bucket_of(j) for j in jobs})
    if uploading:
        mode = f"{'TEST UPLOAD' if args.test_upload else 'UPLOAD'} to bucket {', '.join(buckets)}" \
               + (", REPLACE: the data of the filegroups in this range is deleted first" if args.replace else "") \
               + (f", ONLY the first {args.nrows} rows of each file" if args.nrows else "")
    else:
        mode = "FILES ONLY, no file is read" if args.files_only else "DRY RUN, nothing is written to the database"
    if years is None:
        period = "all years in one job"
    elif isinstance(years, tuple):
        period = "all year folders" if not years[1] else f"year folders from {years[1]} on"
    else:
        period = ', '.join(map(str, years))
    if args.month:
        period += f", month {args.month:02d}"
    nrows = jobs[0]['nrows'] if jobs else None
    print(f"{mode}: {len(jobs)} jobs ({period}), newestfiles {args.newestfiles or 'all'}, "
          f"nrows {nrows or 'all'}, {args.processes} at a time, "
          f"output in {folder}")
    for j in jobs:
        print(f"  {j['site']} {j['datatype']} {j['filegroup']}" + (f" {j['year']}" if j['year'] else ""))
    for line in skipped:
        print(f"  skipped, {line}")
    if not jobs:
        print("ERROR: no jobs, no year folder found", file=sys.stderr)
        sys.exit(EXIT_CANNOT_RUN)

    # Uploads: confirmation, database check and (--replace) deletes, before any file is read
    if uploading:
        try:
            deletes = plan_deletes(jobs, dirconf, years, args.month) if args.replace else []
        except RunError as e:
            print(f"ERROR: {e}", file=sys.stderr)
            sys.exit(EXIT_CANNOT_RUN)
        for d in deletes:
            when = "ALL DATA" if d['start'].year <= 1970 else (
                f"from {d['start']:%Y-%m-%d %H:%M} UTC on" if d['stop'].year >= 2099 else
                f"{d['start']:%Y-%m-%d %H:%M} .. {d['stop']:%Y-%m-%d %H:%M} UTC")
            print(f"  will delete  {d['bucket']}  {d['predicate']}  {when}")
        if not args.yes:
            if not sys.stdin.isatty():
                print("ERROR: uploads need a confirmation, run in a terminal or add --yes", file=sys.stderr)
                sys.exit(EXIT_CANNOT_RUN)
            what = "delete and upload" if deletes else "upload"
            if input(f"\nType 'yes' to {what} ({len(jobs)} jobs, bucket {', '.join(buckets)}): ").strip() != 'yes':
                print("Cancelled, nothing was written to the database.")
                sys.exit(EXIT_CANNOT_RUN)
        folder.mkdir(parents=True, exist_ok=True)
        earliest = min((dt.datetime(int(j['year']), j.get('month') or 1, 1, tzinfo=dt.timezone.utc)
                        for j in jobs if j['year']), default=None)
        try:
            prepare_upload(dirconf, set(buckets), earliest, deletes)
        except RunError as e:
            print(f"ERROR: {e}", file=sys.stderr)
            sys.exit(EXIT_CANNOT_RUN)
        finally:
            if deletes:
                pd.DataFrame(deletes, columns=DELETE_COLS).to_csv(folder / f"0-3_{folder.name}_deleted.csv",
                                                                  index=False)

    try:
        if args.processes > 1:
            with multiprocessing.Pool(processes=args.processes) as pool:
                results = pool.map(run_job, jobs, chunksize=1)
        else:
            results = [run_job(j) for j in jobs]
    except KeyboardInterrupt:
        # Ctrl+C: stop here, no combined output. After --replace, the deleted years are only
        # partly uploaded until the call is run again.
        print(f"\nINTERRUPTED: the jobs did not finish, no combined output. Job folders: {folder}"
              + ("\nThe data of the deleted years is incomplete in the database: run the same call again."
                 if uploading and args.replace else
                 "\nUploads are incomplete: run the same call again." if uploading else ""),
              file=sys.stderr)
        sys.exit(EXIT_CANNOT_RUN)

    # One HTML page per run folder, a failing page does not fail the scan
    for res in results:
        if res['run_folder']:
            try:
                res['report'] = str(build_report(Path(res['run_folder'])))
            except Exception as e:
                print(f"WARNING: HTML page for {res['run_folder']} not written: {type(e).__name__}: {e}")

    print(f"\n===== {len(results)} jobs =====")
    for res in results:
        _job_line(res, files_only=args.files_only)

    # The reports of all jobs combined, and one page for the call (scan_combine.py)
    try:
        write_scan(results, folder=folder, files_only=args.files_only, mode=mode)
        _print_details(str(folder), files_only=args.files_only)
        print(f"\nOutput: {folder}")
        print(f"  page: {next(folder.glob('0-1_*_report.html'), folder)}")
    except Exception as e:
        print(f"WARNING: combined output not written: {type(e).__name__}: {e}")
    sys.exit(max((r['exit_code'] for r in results), default=EXIT_OK))


if __name__ == '__main__':
    main()
