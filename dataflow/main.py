# https://medium.com/swlh/getting-started-with-influxdb-and-pandas-b957645434d0
# https://influxdb-client.readthedocs.io/en/latest/
# https://www.influxdata.com/blog/getting-started-with-python-and-influxdb-v2-0/
# https://github.com/influxdata/influxdb-client-python
# https://docs.influxdata.com/influxdb/cloud/tools/client-libraries/python/#query-data-from-influxdb-with-python
import datetime as dt
import importlib.metadata
import logging
import os
import re
import sys
import threading
import time
import traceback
# Ignore future warnings for pandas 3.0
import warnings
from itertools import chain
from pathlib import Path

import numpy as np
import pandas as pd
from influxdb_client import InfluxDBClient
from influxdb_client import WriteOptions
from influxdb_client.client.exceptions import InfluxDBError
from influxdb_client.client.write.dataframe_serializer import data_frame_to_list_of_points
# Escape tables of influxdb-client, so the lines built in _line_protocol are escaped exactly
# like the lines the client builds from a DataFrame
from influxdb_client.client.write.point import _ESCAPE_KEY, _ESCAPE_MEASUREMENT, _ESCAPE_STRING
from influxdb_client.client.write_api import PointSettings
from pandas import DataFrame
from urllib3.exceptions import MaxRetryError
from single_source import get_version

warnings.simplefilter(action='ignore', category=FutureWarning)

# check imports
try:
    # For CLI
    from .filescanner.filescanner import FileScanner
    from .filetypereader.filetypereader import FileTypeReader
    from .filetypereader.funcs import get_conf_filetypes, read_configfile, remove_unnamed_cols, \
        rename_unnamed_units, add_units_row, remove_index_duplicates, sort_timestamp, sanitize_data, \
        remove_bad_data_rows, remove_orig_timestamp_cols, combine_duplicate_cols, ORIG_TIMESTAMP_COLS, ConfigError
    from .common import logger, cli, unitsreport, dbcheck
    from .common.times import make_run_id, DetectFrequency, add_timezone_to_timestamp
    from .rawfuncs import ch_cha, ch_fru, common
    from .filetypereader.special_format_alternating import special_format_alternating
    from .filetypereader.special_format_icosseq import special_format_icosseq
except ImportError:
    # For local machine
    from filescanner.filescanner import FileScanner
    from filetypereader.filetypereader import FileTypeReader
    from dataflow.filetypereader.funcs import get_conf_filetypes, read_configfile, remove_unnamed_cols, \
        rename_unnamed_units, add_units_row, remove_index_duplicates, sort_timestamp, sanitize_data, \
        remove_bad_data_rows, remove_orig_timestamp_cols, combine_duplicate_cols, ORIG_TIMESTAMP_COLS, ConfigError
    from common import logger, cli, unitsreport, dbcheck
    from common.times import make_run_id, DetectFrequency, add_timezone_to_timestamp
    from rawfuncs import ch_cha, ch_fru, common
    from filetypereader.special_format_alternating import special_format_alternating
    from filetypereader.special_format_icosseq import special_format_icosseq

pd.set_option('display.width', 1000)
pd.set_option('display.max_columns', 15)
pd.set_option('display.max_rows', 20)

# Column names of columns that are used as tags in the database
tags = [
    'site',
    'varname',
    'units',
    'raw_varname',
    'raw_units',
    'hpos',
    'vpos',
    'repl',
    'data_raw_freq',
    'freq',
    # 'freqfrom',
    'filegroup',
    'config_filetype',
    'data_version',
    'gain',
    'offset'
]

# Exit codes of the CLI, so that cron (and scripts) can see whether a run worked
EXIT_OK = 0  # All files processed (skipped files, e.g. 0 bytes, are not failures)
EXIT_CANNOT_RUN = 1  # Run could not start (missing configs or folders) or crashed
EXIT_PARTIAL = 2  # Run finished, but files failed or database writes failed

# HTTP status codes of failed writes that concern only the data that was sent (e.g. a
# field type conflict). All other write errors (no connection, wrong token, missing
# bucket, server error) also affect all following writes, so the run stops uploading.
_FILE_SPECIFIC_WRITE_ERRORS = (400, 413, 422)

# Reading is faster than writing, so the queue of the batching write api grows. Before each
# write, the run waits while more points than this are not yet confirmed by the database, so
# the queue at the end is small and close() (max_close_wait) can write it in time. Without the
# wait, uploads of millions of points lost the end of the queue when closing.
_MAX_UNCONFIRMED_POINTS = 500_000
# Points per write request of the batching write api (DataFlow argument batch_size, CLI --batch-size).
# Fewer, larger requests write faster than the former 5_000 (test upload of one month: about a quarter faster).
BATCH_SIZE_DEFAULT = 50_000
# Stop waiting (and uploading) when no batch was confirmed or failed for this long (s). A batch
# that hangs ends after its retries (timeout 60 s, 5 retries, up to 30 s apart): about 9 min.
_MAX_WRITE_STALL = 900


class RunError(Exception):
    """The run cannot start, e.g. a config or a folder is missing"""


# --- Line protocol (issue #39) ---------------------------------------------------------
# Before, each variable was written as a DataFrame with one column per tag, and
# influxdb-client built the line protocol row by row (about 63 ms per variable with
# 8640 rows, 12 ms without tags). The tags are the same in all rows (except gain/offset
# series from rawfuncs), so _line_protocol builds the tag part once per variable. The
# lines must be exactly the ones the client built from the DataFrame (same tag order,
# escaping, number and timestamp format), otherwise the database would get new series.
# The rules below copy influxdb-client 1.50.0 (DataframeSerializer), including its quirks:
#   - tags are sorted by key
#   - a tag column without NaN/None is escaped with _ESCAPE_KEY; an empty string value is
#     written as 'nan' (the client replaces '' with NaN after deciding the format)
#   - a tag column with NaN/None: those rows (and '') leave the tag out, the other values
#     are escaped with _ESCAPE_STRING (no escaping of ' ', ',' and '=')
#   - field: str() of the Python value ('i' suffix for integers), time: int(ns / 1e9)

_TAGS_SORTED = sorted(tags)


def _align_like_setitem(series: pd.Series, index: pd.Index) -> pd.Series:
    """The values that 'df[col] = series' stores in a frame with this index

    Same index: unchanged. Otherwise (e.g. data times a gain series with other
    timestamps) aligned to the index, missing values are NaN.
    """
    return series if series.index.equals(index) else series.reindex(index)


def _line_protocol_tag(key: str, value, index: pd.Index):
    """Tag part ',key=value' as the client writes it for the tag column 'df[key] = value'

    Returns one string for all rows, or a list with one string per row of 'index' ('' for
    rows without the tag), e.g. for a gain series from a rawfunc.
    """
    k = str(key).translate(_ESCAPE_KEY)
    # Fast paths for the usual scalar values (same result as the general rule below)
    if type(value) is str:
        return f",{k}=nan" if value == '' else f",{k}={value.translate(_ESCAPE_KEY)}"
    if type(value) is int:
        return f",{k}={value}"
    if type(value) is float:
        return '' if np.isnan(value) else f",{k}={value}"

    # General rule: build the column like 'df[key] = value' and apply the client's rules
    constant = not isinstance(value, pd.Series)
    if constant:
        tmp = pd.DataFrame(index=pd.RangeIndex(1))
        tmp[key] = value
        col = tmp[key]
    else:
        col = _align_like_setitem(value, index)
    has_null = bool(col.isnull().any())
    segments, cache = [], {}
    for v in col:  # Python values, like the client gets them
        ckey = (type(v), v)  # With the type: 1, 1.0 and True are equal keys, but not equal text
        try:
            seg = cache.get(ckey)
        except TypeError:  # Not hashable
            seg = ckey = None
        if seg is None:
            if isinstance(v, str) and v == '':
                v = np.nan  # The client replaces '' with NaN in tag columns
            if has_null:
                seg = '' if pd.isna(v) else f",{k}={str(v).translate(_ESCAPE_STRING)}"
            else:
                seg = f",{k}={str(v).translate(_ESCAPE_KEY)}"
            if ckey is not None:
                cache[ckey] = seg
        segments.append(seg)
    if constant:
        return segments[0]
    return segments


def _line_protocol_client(measurement: str, field: str, values: pd.Series, tagvalues: dict) -> list[str]:
    """Lines built by influxdb-client from a DataFrame, like the write before issue #39

    Used by _line_protocol for cases it does not build itself (not expected in practice).
    """
    var_df = values.to_frame(name=field)
    for tag in tags:
        var_df[tag] = tagvalues[tag]
    return data_frame_to_list_of_points(var_df, PointSettings(), 's',
                                        data_frame_measurement_name=measurement,
                                        data_frame_tag_columns=tags)


def _line_protocol(measurement: str, field: str, values: pd.Series, tagvalues: dict) -> list[str]:
    """Line protocol for one variable, timestamp precision seconds

    'values': the data without NaN, with a DatetimeIndex; 'tagvalues': value of each tag
    in 'tags' (scalar, or a series aligned to 'values'). The lines are byte for byte the
    lines influxdb-client builds when the same data is written as a DataFrame with one
    column per tag (write(record=df, data_frame_measurement_name=measurement,
    data_frame_tag_columns=tags, write_precision='s')).
    """
    dtype = values.dtype
    if (not isinstance(field, str) or field in tags or not isinstance(dtype, np.dtype)
            or dtype.kind not in 'fiub'):
        # A field named like a tag, a field name that is not a string, or data that is not
        # a plain number (would be a string field): let the client build the lines
        return _line_protocol_client(measurement, field, values, tagvalues)
    if values.empty:
        return []

    index = values.index
    # Timestamps like the client: UTC if without time zone, int(ns / 1e9). The client calls
    # pd.to_datetime(index, unit='s'), which returns a DatetimeIndex unchanged (but slowly)
    ts = index if isinstance(index, pd.DatetimeIndex) else pd.to_datetime(index, unit='s')
    if ts.tzinfo is None:
        ts = ts.tz_localize('UTC')
    seconds = (ts.as_unit('ns').asi8 / 1e9).astype(np.int64).tolist()
    numbers = values.to_numpy().tolist()  # Python float/int/bool, str() like in the client
    suffix = 'i' if dtype.kind in 'iu' else ''

    measurement = str(measurement).translate(_ESCAPE_MEASUREMENT)
    fieldkey = field.translate(_ESCAPE_KEY)
    segments = [_line_protocol_tag(key=tag, value=tagvalues[tag], index=index) for tag in _TAGS_SORTED]
    if all(isinstance(s, str) for s in segments):
        head = f"{measurement}{''.join(segments)} {fieldkey}="
        return [f"{head}{v}{suffix} {t}" for v, t in zip(numbers, seconds)]
    # Some tags change between rows (gain/offset from rawfuncs)
    columns = [s if isinstance(s, list) else [s] * len(index) for s in segments]
    return [f"{measurement}{''.join(row)} {fieldkey}={v}{suffix} {t}"
            for row, v, t in zip(zip(*columns), numbers, seconds)]


def _is_windows_path(path) -> bool:
    """True for paths like 'F:\\data' or '\\\\server\\share' (from dirs.yaml)

    On Linux these are not absolute paths: they would be read as relative paths
    below the current folder (e.g. the working directory of cron).
    """
    s = str(path)
    return s.startswith('\\\\') or bool(re.match(r'^[A-Za-z]:[\\/]', s))


# Report 1-2: files without filetype, one row per name pattern
NO_FILETYPE_COLS = ['name_pattern', 'n_files', 'reason', 'first_mtime', 'last_mtime', 'folders', 'example_file']


def no_filetype_table(filescanner_df: pd.DataFrame) -> pd.DataFrame:
    """Files without filetype grouped by name pattern (every digit as '#'), so that files of
    one kind (e.g. one per day) are one row, to write the 'filetype_id' of a new filetype"""
    df = filescanner_df.loc[filescanner_df['config_filetype'] == '-not-defined-'].copy()
    if df.empty:
        return pd.DataFrame(columns=NO_FILETYPE_COLS)
    df['name_pattern'] = df['filename'].map(lambda f: re.sub(r'\d', '#', str(f)))
    df['folder'] = df['filepath'].map(lambda p: str(Path(p).parent))

    def _folders(s, n_max=3):
        v = sorted(set(s))
        return '; '.join(v[:n_max]) + (f"; ... ({len(v)} folders)" if len(v) > n_max else "")

    def _reasons(s, n_max=3):
        v = sorted(set(str(r) for r in s if r))
        return ' | '.join(v[:n_max]) + (f" | ... ({len(v)} reasons)" if len(v) > n_max else "")

    if 'no_filetype_reason' not in df.columns:
        df['no_filetype_reason'] = ''
    out = df.groupby('name_pattern', sort=True).agg(
        n_files=('filepath', 'size'),
        reason=('no_filetype_reason', _reasons),
        first_mtime=('filemtime', 'min'),
        last_mtime=('filemtime', 'max'),
        folders=('folder', _folders),
        example_file=('filepath', lambda s: str(s.iloc[-1]))).reset_index()
    return out.sort_values(['n_files', 'name_pattern'], ascending=[False, True])[NO_FILETYPE_COLS]


# Report 1-1: filetypes of the config and the files they matched
FILETYPES_COLS = ['filetype', 'status', 'n_files', 'priority', 'filetype_id', 'filetype_dateparser',
                  'valid_from', 'valid_to', 'n_vars']


def filetypes_table(conf_filetypes: dict, filescanner_df: pd.DataFrame, period=None) -> pd.DataFrame:
    """One row per filetype, in the order they are checked. status: 'ok' (files found),
    'no files' (valid in the scanned period, but no file matched), 'not valid in period'
    (period: (first, last) datetime of the scanned year/month, None for all years),
    'ignored' (name ends with -IGNORE)"""
    counts = filescanner_df['config_filetype'].value_counts() if len(filescanner_df) else pd.Series(dtype=int)
    rows = []
    for ft, conf in conf_filetypes.items():
        n = int(counts.get(ft, 0))
        v_from, v_to = conf.get('filetype_valid_from'), conf.get('filetype_valid_to')
        if str(ft).endswith('-IGNORE'):
            status = 'ignored'
        elif n:
            status = 'ok'
        elif period and v_from is not None and v_to is not None and (v_from > period[1] or v_to < period[0]):
            status = 'not valid in period'
        else:
            status = 'no files'
        n_vars = sum(len(conf.get(k) or {}) for k in ('data_vars', 'data_vars2') if isinstance(conf.get(k), dict))
        _list = lambda x: ' '.join(map(str, x)) if isinstance(x, list) else str(x)
        rows.append(dict(filetype=ft, status=status, n_files=n, priority=conf.get('filetype_priority', 0),
                         filetype_id=_list(conf.get('filetype_id')),
                         filetype_dateparser=_list(conf.get('filetype_dateparser')),
                         valid_from=v_from, valid_to=v_to, n_vars=n_vars))
    return pd.DataFrame(rows, columns=FILETYPES_COLS)


# Report 3-1: variables of the config and of the files, per filetype
COVERAGE_COLS = ['config_filetype', 'raw_varname', 'status', 'in_config', 'field', 'measurement',
                 'units_config', 'units_header', 'units_lookup', 'units_source', 'units_missing', 'units_note',
                 'n_files_read', 'n_files_found', 'n_files_with_data', 'n_values', 'first_date', 'last_date',
                 'first_file', 'last_file']


def coverage_table(column_rows: list[dict], conf_filetypes: dict, conf_unitmapper: dict) -> pd.DataFrame:
    """One row per variable of a filetype: all variables of 'data_vars' and all columns of
    the files that were read, so that both directions show (in the files but not in the
    config, in the config but not in the files).

    column_rows: one dict per column and file with config_filetype, raw_varname, raw_units,
    filename, n_values, first_date, last_date (of the values in the file).
    status: 'ok', 'not in config' (not uploaded), 'not in files', 'no data' (found, but empty
    in all files), 'in some files'. 'data_vars' is a whitelist of allowed variables and files
    change over time, so only 'not in config' needs a look; the others are information.
    Units (variables in the config): units_lookup is the unit looked up in units.yaml (the
    config 'units:', or the file header if 'units: false'), units_source where it is from,
    units_missing the ones that are not a key in units.yaml (these variables get units
    '-not-defined-'). units_note: the config unit differs from the file header.
    Dates in UTC.
    """
    if not column_rows:
        return pd.DataFrame(columns=COVERAGE_COLS)
    df = pd.DataFrame(column_rows)
    for c in ('first_date', 'last_date'):
        df[c] = pd.to_datetime(df[c], utc=True, errors='coerce')
    rows = []
    for ft, g in df.groupby('config_filetype', sort=True):
        conf = conf_filetypes.get(ft, {})
        cvars = {}
        for key in ('data_vars', 'data_vars2'):
            if isinstance(conf.get(key), dict):
                cvars.update(conf[key])
        n_read = g['filename'].nunique()
        found = {}
        for name, gv in g.groupby('raw_varname', sort=False):
            found[name] = dict(n_found=gv['filename'].nunique(),
                               n_data=gv.loc[gv['n_values'] > 0, 'filename'].nunique(),
                               n_values=int(gv['n_values'].sum()),
                               first_date=gv['first_date'].min(), last_date=gv['last_date'].max(),
                               units=sorted(set(str(u) for u in gv['raw_units'])),
                               first=gv['filename'].min(), last=gv['filename'].max())
        for name in list(cvars) + sorted(n for n in found if n not in cvars):
            in_config = name in cvars
            settings = cvars.get(name) if isinstance(cvars.get(name), dict) else {}
            f = found.get(name, dict(n_found=0, n_data=0, n_values=0, first_date=None, last_date=None,
                                     units=[], first='', last=''))
            if not in_config:
                status = 'not in config'
            elif not f['n_found']:
                status = 'not in files'
            elif not f['n_data']:
                status = 'no data'
            elif f['n_found'] < n_read:
                status = 'in some files'
            else:
                status = 'ok'
            u_conf = settings.get('units') if in_config else None
            lookup, source, missing, note = [], '', [], ''
            if in_config:
                # Same rule as unitsreport.missing_unit_of_var and _get_units_naming_convention
                if u_conf:
                    lookup, source = [str(u_conf)], unitsreport.SOURCE_CONFIG
                    if any(u not in ('-not-given-', str(u_conf)) for u in f['units']):
                        note = 'config differs from file header'
                else:
                    lookup, source = f['units'], unitsreport.SOURCE_FILE
                missing = [u for u in lookup if u not in conf_unitmapper]
            rows.append(dict(config_filetype=ft, raw_varname=name, status=status, in_config=in_config,
                             field=settings.get('field', ''), measurement=settings.get('measurement', ''),
                             units_config='' if not in_config else ('false' if u_conf is False else u_conf),
                             units_header='; '.join(f['units']), units_lookup='; '.join(lookup),
                             units_source=source, units_missing='; '.join(missing), units_note=note,
                             n_files_read=n_read, n_files_found=f['n_found'], n_files_with_data=f['n_data'],
                             n_values=f['n_values'], first_date=f['first_date'], last_date=f['last_date'],
                             first_file=f['first'], last_file=f['last']))
    return pd.DataFrame(rows, columns=COVERAGE_COLS)


class DataFlow:

    def __init__(
            self,
            site: str,
            datatype: str,
            access: str,
            filegroup: str,
            dirconf: str,
            year: int = None,
            month: int = None,
            filelimit: int = 0,
            newestfiles: int = 0,
            nrows: int = None,
            testupload: bool = False,
            ingest: bool = True,
            scan_only: bool = False,
            detect_freq: bool = True,
            dir_out: str = None,
            batch_size: int = BATCH_SIZE_DEFAULT
    ):
        """Runs the whole job

        Not on the CLI, for local scripts such as local_run/scan_files_vars.py:
        - dir_out: the run folder itself (reports and log), e.g. a job folder inside the folder
          of a scan; default <out dir from dirs.yaml>/runs/<site>/<datatype>/<filegroup>/<run id>.
        - scan_only: only scan for files and write reports 1-*, read no file.
        - detect_freq: False skips the detection of the time resolution of each file (faster);
          the 'freq' tag is then 'data_raw_freq' of the config. Only for dry runs (ingest=False),
          an upload with other 'freq' tags than a normal run would create second series.

        Also on the CLI (--batch-size):
        - batch_size: points per write request to the database (uploads only).
        """
        if not isinstance(batch_size, int) or batch_size < 1:
            raise RunError(f"batch_size must be a whole number of 1 or more, not {batch_size!r}")
        if ingest and not detect_freq:
            raise RunError("detect_freq=False only works for dry runs (ingest=False): the 'freq' tag "
                           "would differ from normal runs and create second series in the database")

        # Args
        self.site = site
        self.datatype = datatype
        self.access = access
        self.filegroup = filegroup
        self.dirconf = Path(dirconf)
        self.year = year
        self.month = month
        self.filelimit = filelimit
        self.newestfiles = newestfiles
        self.nrows = nrows
        self.testupload = testupload  # If True, upload data to 'a' bucket in database
        self.ingest = ingest  # If False, the upload part of the script will be skipped
        self.scan_only = scan_only
        self.detect_freq = detect_freq
        self.dir_out = dir_out
        self.batch_size = batch_size
        self.t_start = time.perf_counter()
        self.started = dt.datetime.now()

        # Read configs
        (self.conf_filetypes,
         self.conf_unitmapper,
         self.conf_dirs,
         self.conf_db) = self._read_configs()

        # Run ID
        _year = "ALL" if not self.year else str(self.year).zfill(4)
        _month = "ALL" if not self.month else str(self.month).zfill(2)
        self.run_id = make_run_id(prefix="DF", suffix=f"{_year}-{_month}")

        # Set directories
        self.dir_out_run, self.dir_source = self._setdirs()

        # Logger
        (self.log,
         self.logfile_name) = logger.setup_logger(run_id=f"{self.run_id}", dir_out_run=self.dir_out_run,
                                                  name=self.run_id)
        self.version = self._get_version()
        self._log_start()

        # Inititate variable for connection to database, only filled if varscanner is executed
        # self.dbc = None

        self.filescanner_filetypes_df = pd.DataFrame()  # Collect info about found files
        # Info for each variable and each file (reports 3-* and 2-0). Collected as lists of
        # dicts and turned into tables once in _store_info_csv: growing a DataFrame with
        # pd.concat per row gets slower with every row (issue #43).
        self._varscanner_rows = []
        self._filedata_details_rows = []
        # Every column of every file that was read, also empty ones (report 3-1)
        self._column_rows = []
        self.varscanner_df = pd.DataFrame()
        self.filedata_details_df = pd.DataFrame()

        # Counts for the run summary, filled by _varscanner
        self.stats = dict(files_done=0, files_skipped=0, files_failed=0, files_not_processed=0,
                          uploaded=0, empty=0, not_greenlit=0, freq_mismatch=0)
        self.failed_files = []  # (filepath, error) for files that raised an error
        self.unreadable = []  # (path, error) for folders and files the filescanner could not read
        self.units_missing = []  # One record per variable and file with units not in units.yaml
        self.units_missing_per_unit = pd.DataFrame()  # Report 3-2, filled in _store_info_csv

        # Database writes, filled by the write callbacks (they run in a background thread)
        self._write_lock = threading.Lock()
        self.writes = dict(points_sent=0, points_ok=0, points_failed=0, batches_failed=0,
                           errors=[], stop_uploads=False, wait_s=0.0)
        # Series and timestamps written, counted in the database after the upload (report 4-1)
        self._sent = dbcheck.SentSeries()
        self.dbcheck = dict(ran=False, series=0, points=0, series_missing=0, points_missing=0, error='')

        self.exit_code = EXIT_OK  # Set at the end of run(), returned by the CLI
        self.run()

    def run(self):
        crashed = False
        try:
            self.filescanner_filetypes_df = self._filescanner()

            # Check if any files were found
            if len(self.filescanner_filetypes_df) == 0:
                self.log.warning(f"No files with a filetype found for filegroup {self.filegroup} "
                                 f"in {self.dir_source}, nothing to do.")
            elif self.scan_only:
                self.log.info("Scan only, no file is read.")
            else:
                self._varscanner()
        except Exception as e:
            # Errors in single files are handled in _varscanner, this is for everything else
            crashed = True
            self.log.error(f"Run stopped by an unexpected error: {type(e).__name__}: {e}")
            self.log.debug(f"Traceback:\n{traceback.format_exc()}")
        except BaseException as e:
            # E.g. Ctrl+C (KeyboardInterrupt): not an 'Exception', so before the run ended with
            # exit code 0. Log it, end with exit code 1, then let it stop the program.
            crashed = True
            self.log.error(f"Run interrupted ({type(e).__name__}): files not processed, database writes "
                           f"may be incomplete.")
            raise
        finally:
            self.exit_code = self._get_exit_code(crashed=crashed)
            self._store_failed_files_csv()
            self._log_end()
            logger.close_logger(self.log)

    def _get_exit_code(self, crashed: bool) -> int:
        if crashed:
            return EXIT_CANNOT_RUN
        w = self.writes
        # Points sent but neither written nor failed (e.g. the check after closing did not run)
        unconfirmed = w['points_sent'] - w['points_ok'] - w['points_failed']
        if self.stats['files_failed'] or self.stats['files_not_processed'] or w['points_failed'] \
                or unconfirmed > 0 or self.unreadable or self.dbcheck['points_missing'] or self.dbcheck['error']:
            return EXIT_PARTIAL
        return EXIT_OK

    def _store_failed_files_csv(self) -> None:
        """Report 4-0: files that raised an error (only written if there are any)"""
        if self.failed_files:
            outfile = self.dir_out_run / f"4-0_{self.run_id}_failed_files.csv"
            pd.DataFrame(self.failed_files, columns=['filepath', 'error']).to_csv(outfile, index=False)

    def _filescanner(self) -> pd.DataFrame:
        """Call FileScanner"""
        self.log.debug(f"Scanning {self.dir_source} for files ...")
        filescanner = FileScanner(dir_src=self.dir_source,
                                  site=self.site,
                                  datatype=self.datatype,
                                  filegroup=self.filegroup,
                                  filelimit=self.filelimit,
                                  newestfiles=self.newestfiles,
                                  conf_filetypes=self.conf_filetypes,
                                  logger=self.log,
                                  testupload=self.testupload)
        filescanner.run()
        filescanner_df = filescanner.get_results()

        # Folders and files that could not be read (exit code 2)
        self.unreadable = filescanner.unreadable
        if self.unreadable:
            outfile = self.dir_out_run / f"1-4_{self.run_id}_filescanner_unreadable.csv"
            pd.DataFrame(self.unreadable, columns=['path', 'error']).to_csv(outfile, index=False)

        # All found files with their filetype (-not-defined- if none, ending in -IGNORE if ignored)
        outfile = self.dir_out_run / f"1-0_{self.run_id}_filescanner.csv"
        filescanner_df.to_csv(outfile, index=False)

        # Files with found filetype. Each file once, by full path: files with the same name
        # in different folders are all processed (before, only the first one was).
        filescanner_filetypes_df = filescanner_df.loc[filescanner_df['config_filetype'] != '-not-defined-', :].copy()
        filescanner_filetypes_df = \
            filescanner_filetypes_df[~filescanner_filetypes_df['filepath'].astype(str).duplicated(keep='first')]
        _same_name = filescanner_filetypes_df['filename'].duplicated(keep=False)
        if _same_name.any():
            # E.g. a corrected and an older copy of a file: the data of the file processed
            # last (sorted by path) is the one that stays in the database
            self.log.warning(f"{_same_name.sum()} files have the same name as a file in another folder, "
                             f"all are processed (see the log file)")
            for filepath in filescanner_filetypes_df.loc[_same_name, 'filepath']:
                self.log.debug(f"Same filename in more than one folder: {filepath}")

        # Summary: console shows counts per filetype, the log file lists every file
        n_all = len(filescanner_df)
        n_ft = len(filescanner_filetypes_df)
        _kept = f" (newest {n_all} of {filescanner.n_found} kept, -n {self.newestfiles})" \
            if self.newestfiles and filescanner.n_found > n_all else ""
        _ign = f", {filescanner.n_ignored} skipped by extension/name" if filescanner.n_ignored else ""
        self.log.info(f"Files: {n_all} found{_kept}, {n_ft} with filetype, "
                      f"{n_all - n_ft} without filetype{_ign}")
        for ft, n in filescanner_filetypes_df['config_filetype'].value_counts().sort_index().items():
            self.log.info(f"  {n:>5}  {ft}")
        # Every file with its filetype is already in the log ('Found file #n', filescanner)

        # Filetypes of the config with the number of files they matched
        outfile = self.dir_out_run / f"1-1_{self.run_id}_filescanner_filetypes.csv"
        filetypes_df = filetypes_table(conf_filetypes=self.conf_filetypes, filescanner_df=filescanner_df,
                                       period=self._scan_period())
        filetypes_df.to_csv(outfile, index=False)
        _unused = filetypes_df.loc[filetypes_df['status'] == 'no files', 'filetype'].tolist()
        if _unused:
            self.log.info(f"  {len(_unused)} filetypes valid in this period matched no file (see 1-1_*.csv)")

        # Files without filetype, one row per name pattern (the files are in 1-0)
        outfile = self.dir_out_run / f"1-2_{self.run_id}_filescanner_filetype_not_defined.csv"
        no_filetype_table(filescanner_df).to_csv(outfile, index=False)

        # Files skipped because of their extension or name
        outfile = self.dir_out_run / f"1-3_{self.run_id}_filescanner_skipped.csv"
        pd.DataFrame(filescanner.skipped, columns=['filepath', 'reason']).to_csv(outfile, index=False)

        return filescanner_filetypes_df

    def _scan_period(self):
        """(first, last) datetime of the year/month folder that is scanned, None for all years"""
        if not self.year:
            return None
        if not self.month:
            return dt.datetime(self.year, 1, 1), dt.datetime(self.year, 12, 31, 23, 59, 59)
        _next = dt.datetime(self.year + (self.month == 12), self.month % 12 + 1, 1)
        return dt.datetime(self.year, self.month, 1), _next - dt.timedelta(seconds=1)

    def _varscanner(self):
        """Scan files found by 'filescanner' for variables and upload to database

        """

        # Database client and write api only for uploads. A dry run (ingest=False) does
        # not create them, so it never connects to the database.
        # timeout: ms per HTTP request. Before 999_000 (about 16 min), so a hung request
        # blocked the cron job that long before a retry (issue #46).
        self.client = InfluxDBClient(url=self.conf_db['url'], token=self.conf_db['token'], org=self.conf_db['org'],
                                     timeout=60_000, enable_gzip=True) if self.ingest else None

        # Messages of the database client (retries, failed batches) go to the log file
        # of this run instead of stderr. Failed writes are also counted by the write
        # callbacks and shown on the console (see _on_write_error).
        lib_logger = logging.getLogger('influxdb_client')
        lib_handlers = [h for h in self.log.handlers if isinstance(h, logging.FileHandler)]
        for h in lib_handlers:
            lib_logger.addHandler(h)
        lib_propagate = lib_logger.propagate
        lib_logger.propagate = False

        write_api = self._open_write_api() if self.ingest else None
        loop_done = False
        try:
            n_files = len(self.filescanner_filetypes_df)
            for file_num, (file_ix, file_info) in enumerate(self.filescanner_filetypes_df.iterrows(), start=1):
                tag = f"[{file_num}/{n_files}]"  # Prefix for all console lines about this file

                if self.writes['stop_uploads']:
                    # The database cannot be reached (or rejects all writes), all further
                    # uploads would fail as well, after minutes of retries per file.
                    self.stats['files_not_processed'] = n_files - file_num + 1
                    self.log.error(f"Stopped before file {tag}: uploads to the database fail "
                                   f"({self.stats['files_not_processed']} files not processed).")
                    break

                self.log.info(f"{tag} {file_info['filename']}")
                try:
                    self._process_file(file_info=file_info, tag=tag, write_api=write_api)
                except Exception as e:
                    # One bad file must not stop the run: log it, remember it, continue
                    self.stats['files_failed'] += 1
                    self.failed_files.append((str(file_info['filepath']), f"{type(e).__name__}: {e}"))
                    self.log.error(f"{tag} FAILED, file skipped: {type(e).__name__}: {e}")
                    self.log.debug(f"{tag} Traceback:\n{traceback.format_exc()}")
                    if self.ingest:
                        self.log.debug(f"{tag} Variables of this file that were written before the "
                                       f"error stay in the database.")
            loop_done = True
        finally:
            # Write the remaining batches. close() waits at most 'max_close_wait' (5 min)
            # for batches that are still retrying, then drops them without a callback.
            if self.ingest and self.writes['points_sent']:
                self.log.debug("Waiting for the remaining database writes ...")
            # The write check also runs when closing is interrupted (e.g. a second Ctrl+C)
            try:
                if write_api is not None:
                    write_api.close()
                if self.client is not None:
                    self.client.close()
            finally:
                if self.ingest:
                    self._check_run_writes()
            # Not after an interruption (e.g. Ctrl+C), the exception goes on
            if loop_done and self.ingest and len(self._sent):
                self._check_db()
            for h in lib_handlers:
                lib_logger.removeHandler(h)
            lib_logger.propagate = lib_propagate
            # Store info about filetypes and found variables to CSV files, also when
            # the loop was interrupted
            self._store_info_csv()

    def _process_file(self, file_info: pd.Series, tag: str, write_api) -> None:
        """Read, format and upload one file"""
        config_filetype = file_info['config_filetype']
        filetypeconf = self.conf_filetypes[config_filetype]
        filepath = file_info['filepath']
        self.log.debug(f"{tag} {filepath}  ->  {config_filetype}")

        # Check if filetype is allowed for varscanner, if not then continue with next file
        ok = self._check_filetype_allowed(config_filetype=config_filetype)
        if not ok:
            self._skip_file(tag, f"filetype {config_filetype} is ignored (name ends in -IGNORE)")
            return

        # Skip files w/ filesize zero
        ok = self._check_filesize_zero(filesize=file_info['filesize'],
                                       filepath=filepath)
        if not ok:
            self._skip_file(tag, "file is empty (0 bytes)")
            return

        # Read data file with config for this filetype
        file_df, read_stats = self._readfile(filepath=filepath,
                                             config_filetype=config_filetype,
                                             filetypeconf=filetypeconf)

        # Remove rows that do not contain a timestamp
        no_date = file_df.index.isnull()
        if no_date.sum() > 0:
            self.log.debug(f"{tag} Removed {no_date.sum()} of {len(file_df)} rows without valid timestamp.")
        # Boolean mask, not a list of labels: with labels, a timestamp that occurs k times
        # would be selected k*k times (issue #38)
        file_df = file_df[~no_date]

        # Skip empty dataframes
        # It is possible that a file contains data that result in an empty dataframe,
        # one example would be if the file only contains one row of data with '0,0,0,...'.
        # In such a case the filesize is > 0 and thus the previous filesize test is passed
        # but the file needs to be skipped.
        # Similarly, the dataframe can be empty if an empty file was compressed (gzip),
        # which yields filesizes > 0 and thus the script tries to read it. However, since
        # data are completely empty, this yields an empty dataframe.
        if file_df.empty:
            self._skip_file(tag, "no data rows with a valid timestamp")
            return

        # Format special formats to regular data structure
        missed_ids = '-not-relevant-'
        if filetypeconf['data_special_format']:
            file_df, missed_ids = self._format_special_formats(file_df=file_df,
                                                               filetypeconf=filetypeconf,
                                                               config_filetype=config_filetype)

        # Special formats can return two dataframes stored in a list, make consistent
        file_df = [file_df] if not isinstance(file_df, list) else file_df

        filestats = self._loop_file_dataframes(
            filename=file_info['filename'],
            file_df=file_df,
            filetypeconf=filetypeconf,
            config_filetype=config_filetype,
            db_bucket=file_info['db_bucket'],
            missed_ids=missed_ids,
            write_api=write_api,
            read_stats=read_stats,
            ftag=tag)
        self._log_file_result(tag=tag, config_filetype=config_filetype, filestats=filestats)

    def _open_write_api(self):
        """One batching write api for the whole run (issue #40)

        The WriteApi in batching mode is meant to run as a singleton and must be closed at
        the end, which writes the remaining batches. Before, each file opened and closed
        its own write api: closing waits for the queue (at least about one flush interval),
        so reading the next file never overlapped with the upload of the previous one.
        The callbacks report written and failed batches (they run in a background thread).
        https://influxdb-client.readthedocs.io/en/stable/usage.html#batching
        """
        return self.client.write_api(
            write_options=WriteOptions(batch_size=self.batch_size,  # points per write request
                                       flush_interval=1_000,
                                       # the number of milliseconds before the batch is written
                                       jitter_interval=0,
                                       # the number of milliseconds to increase the batch flush interval by a random amount
                                       retry_interval=5_000,
                                       max_retries=5,
                                       max_retry_delay=30_000,
                                       exponential_base=2,
                                       # close() waits at most this long (ms) for batches that
                                       # are still retrying, see _check_run_writes (issue #46)
                                       max_close_wait=300_000),
            success_callback=self._on_write_success,
            error_callback=self._on_write_error,
            retry_callback=self._on_write_retry)

    def _check_db(self) -> None:
        """Count the points of every written series in the database (report 4-1), see
        common/dbcheck.py. Own client with a long timeout: a count over a year of data can take
        longer than the 60 s of the upload client."""
        self.log.debug(f"Database check: counting the points of {len(self._sent)} series ...")
        t0 = time.perf_counter()
        try:
            with InfluxDBClient(url=self.conf_db['url'], token=self.conf_db['token'], org=self.conf_db['org'],
                                timeout=900_000) as client:
                df, totals = dbcheck.check(client, self._sent)
        except Exception as e:
            self.dbcheck.update(ran=True, error=f"{type(e).__name__}: {e}")
            self.log.debug(f"Database check failed:\n{traceback.format_exc()}")
            return
        self.dbcheck.update(ran=True, **totals)
        df.to_csv(self.dir_out_run / f"4-1_{self.run_id}_db_check.csv", index=False)
        self.log.debug(f"Database check: {totals} ({time.perf_counter() - t0:.1f} s)")
        for r in df.loc[df['missing'] > 0].head(20).itertuples():
            self.log.debug(f"  missing {r.missing} of {r.points_sent}: {r.measurement} {r.field} {r.tags}")

    @staticmethod
    def _count_points(data) -> int:
        """Number of points (lines) in a batch of line protocol"""
        if not data:
            return 0
        newline = b'\n' if isinstance(data, bytes) else '\n'
        return data.count(newline) + 1

    def _unconfirmed(self) -> int:
        with self._write_lock:
            w = self.writes
            return w['points_sent'] - w['points_ok'] - w['points_failed']

    def _wait_for_writes(self) -> None:
        """Wait while more than _MAX_UNCONFIRMED_POINTS points are not yet confirmed

        Keeps the queue of the write api small, so close() at the end of the run only has a
        few seconds of writes left. If nothing is confirmed or failed for _MAX_WRITE_STALL
        seconds, uploads stop (like after a failed write that is not file-specific).
        """
        if self._unconfirmed() <= _MAX_UNCONFIRMED_POINTS:
            return
        t0 = last_change = time.monotonic()
        last = self._unconfirmed()
        while (n := self._unconfirmed()) > _MAX_UNCONFIRMED_POINTS and not self.writes['stop_uploads']:
            now = time.monotonic()
            if n != last:
                last, last_change = n, now
            elif now - last_change > _MAX_WRITE_STALL:
                with self._write_lock:
                    self.writes['stop_uploads'] = True
                    if len(self.writes['errors']) < 20:
                        self.writes['errors'].append(f"no write confirmed for {_MAX_WRITE_STALL} s")
                self.log.error(f"Database: no write confirmed for {_MAX_WRITE_STALL} s "
                               f"({n} points waiting), uploads stop.")
                break
            time.sleep(0.1)
        with self._write_lock:
            self.writes['wait_s'] += time.monotonic() - t0

    def _on_write_success(self, conf: tuple, data) -> None:
        """Callback of the write api: a batch was written"""
        with self._write_lock:
            self.writes['points_ok'] += self._count_points(data)

    def _on_write_retry(self, conf: tuple, data, exception: Exception) -> None:
        """Callback of the write api: a batch failed and will be sent again (log file only)"""
        self.log.debug(f"Database write failed, retrying: {type(exception).__name__}: {exception}")

    @staticmethod
    def _describe_write_error(exception: Exception) -> tuple[int | None, str]:
        """HTTP status (None if there was no response) and a short, readable reason"""
        if isinstance(exception, InfluxDBError) and exception.response is not None:
            status = getattr(exception.response, 'status', None)
            return status, f"HTTP {status}: {exception.message}"
        if isinstance(exception, MaxRetryError):
            # No connection (refused, timeout, DNS): the full urllib3 text is very long
            pool = getattr(exception, 'pool', None)
            where = f" to {pool.host}:{pool.port}" if pool is not None else ""
            return None, f"no connection{where} ({type(exception.reason).__name__})"
        return None, f"{type(exception).__name__}: {exception}"

    def _on_write_error(self, conf: tuple, data, exception: Exception) -> None:
        """Callback of the write api: a batch could not be written, also after all retries"""
        n = self._count_points(data)
        status, reason = self._describe_write_error(exception)
        self.log.debug(f"Database write error (full): {type(exception).__name__}: {exception}")
        with self._write_lock:
            self.writes['points_failed'] += n
            self.writes['batches_failed'] += 1
            if len(self.writes['errors']) < 20:
                self.writes['errors'].append(reason)
            if status not in _FILE_SPECIFIC_WRITE_ERRORS:
                self.writes['stop_uploads'] = True
        bucket = conf[0] if conf else '?'
        self.log.error(f"Database write failed ({n} points, bucket {bucket}): {reason}")

    def _check_run_writes(self) -> None:
        """After the write api was closed: were all points of the run written?

        When closing, the write api waits at most 'max_close_wait' (5 min) for
        batches that are still retrying, then drops them without a callback. Such points
        are counted as failed. (The write api has no working flush(), so this can only be
        checked for the whole run, not per file.)
        """
        with self._write_lock:
            sent, ok, failed = self.writes['points_sent'], self.writes['points_ok'], self.writes['points_failed']
        unconfirmed = sent - ok - failed
        self.log.debug(f"Database: {sent} points sent, {ok} written, {failed} failed"
                       + (f", {unconfirmed} not confirmed" if unconfirmed else "")
                       + f"; reading waited {self.writes['wait_s']:.0f} s for the database")
        if unconfirmed > 0:
            with self._write_lock:
                self.writes['points_failed'] += unconfirmed
            self.log.error(f"{unconfirmed} of {sent} points were not confirmed by the database "
                           f"(writing was given up when closing the connection).")

    # Console warning for lost rows or values from this share of the rows, or this number
    # (same thresholds as for rows lost while reading, see FileTypeReader)
    _WARN_SHARE = 0.05
    _WARN_COUNT = 100

    def _log_cleanstats(self, ftag: str, df_ix: int, n_dfs: int, n_rows: int, cleanstats: dict,
                        data_vars: dict) -> None:
        """Log rows and values removed while cleaning one dataframe (issue #22)

        Log file: all counts. Console: a warning when many rows have a duplicate timestamp,
        or many values of a variable in data_vars are not numbers. Rows removed by
        'data_remove_bad_rows' are intended and only go to the log file. Columns that are
        not in data_vars are not uploaded, text in them is normal.
        """
        where = f"{ftag} Dataframe #{df_ix + 1} of {n_dfs}" if n_dfs > 1 else f"{ftag}"
        n_dup = cleanstats['rows_duplicate_timestamp']
        if n_dup:
            msg = f"{where}: {n_dup} rows removed because their timestamp occurs more than once " \
                  f"(the last row of each timestamp is kept)"
            self.log.debug(msg)
            if n_dup >= self._WARN_COUNT or n_dup >= self._WARN_SHARE * (n_rows + n_dup):
                self.log.warning(msg)
        if cleanstats['rows_bad_removed']:
            self.log.debug(f"{where}: {cleanstats['rows_bad_removed']} rows removed by data_remove_bad_rows")
        for col, n in cleanstats['not_numeric_per_column'].items():
            msg = f"{where}: {n} value{'s' if n != 1 else ''} of column {col} not a number, " \
                  f"set to missing (NaN)"
            self.log.debug(msg)
            rawname = col[0] if isinstance(col, tuple) else col
            if (data_vars and rawname in data_vars) and \
                    (n >= self._WARN_COUNT or n >= self._WARN_SHARE * n_rows):
                self.log.warning(msg)

    def _skip_file(self, tag: str, reason: str) -> None:
        """Log a skipped file (console warning) and count it for the run summary"""
        self.stats['files_skipped'] += 1
        self.log.warning(f"{tag} skipped: {reason}")

    def _log_file_result(self, tag: str, config_filetype: str, filestats: dict) -> None:
        """One console line per processed file, and add its counts to the run summary"""
        s = filestats
        st = self.stats
        st['uploaded'] += s['uploaded']
        st['empty'] += s['empty']
        st['not_greenlit'] += s['not_greenlit']
        st['freq_mismatch'] += 1 if s['freq_mismatch'] else 0  # Count files, not dataframes

        if s['rows'] == 0:
            self._skip_file(tag, "no data after formatting (all values missing)")
            return
        st['files_done'] += 1

        period = f"{s['first']:%Y-%m-%d %H:%M} .. {s['last']:%Y-%m-%d %H:%M}"
        freqs = ", ".join(sorted(set(str(f) for f in s['freqs'])))
        action = "uploaded" if self.ingest else "checked"
        details = [f"{s['uploaded']} vars {action}"]
        if s['empty']:
            details.append(f"{s['empty']} empty")
        if s['not_greenlit']:
            details.append(f"{s['not_greenlit']} not in config")
        if s['rawfunc']:
            details.append(f"{s['rawfunc']} from rawfunc")
        self.log.info(f"{' ' * len(tag)} {config_filetype} | {s['rows']} rows {period} | {freqs} | "
                      f"{', '.join(details)}")
        for detected, expected in s['freq_mismatch']:
            self.log.warning(f"{tag} time resolution: detected {detected}, filetype config says {expected}")

    def _store_info_csv(self) -> None:

        self.filedata_details_df = pd.DataFrame(self._filedata_details_rows)
        self.varscanner_df = pd.DataFrame(self._varscanner_rows)

        # Info CSV with info about data for each file found across all filetypes
        if not self.filedata_details_df.empty:
            outfile = self.dir_out_run / f"2-0_{self.run_id}_filedata_details.csv"
            self.filedata_details_df.to_csv(outfile, index=False)

        # Info CSV for each variable found across all filetypes
        if not self.varscanner_df.empty:
            outfile = self.dir_out_run / f"3-0_{self.run_id}_varscanner.csv"
            self.varscanner_df.to_csv(outfile, index=False)

        # Variables of the config and of the files, both directions, per filetype: also the
        # variables not in the config (not uploaded) and the units not in units.yaml
        if self._column_rows:
            outfile = self.dir_out_run / f"3-1_{self.run_id}_varscanner_vars_coverage.csv"
            coverage_table(self._column_rows, conf_filetypes=self.conf_filetypes,
                           conf_unitmapper=self.conf_unitmapper or {}).to_csv(outfile, index=False)

        # Units that are not in units.yaml, one row per unit (only written if there are any).
        # Per variable: report 3-1 (units_missing).
        if self.units_missing:
            per_var = unitsreport.per_var_table(self.units_missing)
            self.units_missing_per_unit = unitsreport.per_unit_table(per_var)
            self.units_missing_per_unit.to_csv(self.dir_out_run / f"3-2_{self.run_id}_units_missing.csv",
                                               index=False)

    def _set_data_raw_freq(self, filetypeconf, df_ix) -> str:
        data_raw_freq = filetypeconf['data_raw_freq']
        if isinstance(data_raw_freq, str):
            pass
        elif isinstance(data_raw_freq, list):
            # Special formats can have two different time resolutions
            # Special format '-ALTERNATING-' can contain data with different time
            # resolutions, which are defined as a list in the config file, e.g., [30min, 10min].
            # To continue processing, the list element is extracted and returned as string.
            # For all other formats, the time resolution is already defined as a string
            # in the config file.
            if filetypeconf['data_special_format'] == '-ALTERNATING-':
                data_raw_freq = str(filetypeconf['data_raw_freq'][0]) if df_ix == 0 else str(
                    filetypeconf['data_raw_freq'][1])
            else:
                raise Exception(f"Only -ALTERNATING- filetypes can have a list of time "
                                f"resolutions, so this settings for 'data_raw_freq' "
                                f"does not work: {data_raw_freq}")
        return data_raw_freq

    def _loop_file_dataframes(self, filename, file_df, filetypeconf, config_filetype,
                              db_bucket, missed_ids, write_api, read_stats: dict = None,
                              ftag: str = '') -> dict:
        """Upload all variables of all dataframes of one file, return counts for the logs"""
        read_stats = read_stats or {}

        filestats = dict(rows=0, first=None, last=None, freqs=[], freq_mismatch=[],
                         uploaded=0, empty=0, not_greenlit=0, rawfunc=0)

        # Format data collection, for each df in list
        for df_ix, df in enumerate(file_df):
            df, cleanstats = self._format_data(df=df, filetypeconf=filetypeconf)
            self._log_cleanstats(ftag=ftag, df_ix=df_ix, n_dfs=len(file_df), n_rows=len(df.index),
                                 cleanstats=cleanstats,
                                 data_vars=filetypeconf['data_vars'] if df_ix == 0 else filetypeconf['data_vars2'])

            # Skip if the dataframe contains no data at all. Note that 'how="all"' is
            # essential here: with the default 'how="any"' a single all-NaN column (e.g.,
            # from a dead sensor) would remove all rows and the complete file would be
            # skipped, although it contains data.
            if not df.notna().to_numpy().any():  # Same as df.dropna(how='all').empty, without a copy
                self.log.debug(f"{ftag} Dataframe #{df_ix + 1} of {len(file_df)} contains no data, skipped.")
                continue

            # Special format -ALTERNATING- has a second set of data_vars
            data_vars = filetypeconf['data_vars'].copy() if df_ix == 0 else filetypeconf['data_vars2'].copy()

            data_raw_freq = self._set_data_raw_freq(filetypeconf=filetypeconf, df_ix=df_ix)

            detected_freqs = self._detect_frequency(df=df, data_raw_freq=data_raw_freq)

            # Collect info about current data
            cur_filedata_details = {
                'filename': filename,
                'filetype': config_filetype,
                'dataframe': df_ix,
                'n_dataframes': len(file_df),
                'freq_detected': detected_freqs['freq_detected'],
                'freqfrom_full': detected_freqs['freqfrom_full'],
                'freqfrom_timedelta': detected_freqs['freqfrom_timedelta'],
                'freqfrom_progressive': detected_freqs['freqfrom_progressive'],
                'freq_config': data_raw_freq,
                'freq_match': detected_freqs['freq_match'],
                'freq_tag': detected_freqs['freq_tag'],
                'firstdate': str(df.index[0]),
                'lastdate': str(df.index[-1]),
                'n_datarows': len(df.index),
                'n_vars': len(df.columns),
                'db_bucket': db_bucket,
                'special_format': filetypeconf['data_special_format'],
                'missed_ids': str(missed_ids),
                # Rows and values lost while reading (counts for the whole file, also for
                # files with two dataframes) and while cleaning this dataframe (issue #22)
                'read_engine': read_stats.get('engine'),
                'read_rows': read_stats.get('rows_read'),
                'read_lines_skipped': read_stats.get('bad_lines_skipped'),
                'read_timestamp_missing': read_stats.get('timestamp_missing'),
                'read_timestamp_invalid': read_stats.get('timestamp_invalid'),
                'clean_rows_duplicate_timestamp': cleanstats['rows_duplicate_timestamp'],
                'clean_rows_bad_removed': cleanstats['rows_bad_removed'],
                'clean_values_not_numeric': cleanstats['values_not_numeric'],
            }

            # Collect filedata details info (report 2-0)
            self._filedata_details_rows.append(cur_filedata_details)

            # Counts for the logs
            filestats['rows'] += len(df.index)
            filestats['first'] = df.index[0] if filestats['first'] is None else min(filestats['first'], df.index[0])
            filestats['last'] = df.index[-1] if filestats['last'] is None else max(filestats['last'], df.index[-1])
            filestats['freqs'].append(detected_freqs['freq_tag'])
            # Warn only when detection found a different, real time resolution. Too few rows
            # for a detection ('irregular') is normal for short files, see _detect_frequency.
            if detected_freqs['freq_match'] is False and not detected_freqs['freq_unstable']:
                filestats['freq_mismatch'].append((detected_freqs['freq_detected'], data_raw_freq))
            self.log.debug(f"{ftag} Dataframe #{df_ix + 1} of {len(file_df)}: {len(df.index)} rows, "
                           f"{len(df.columns)} columns, {df.index[0]} .. {df.index[-1]}, "
                           f"time resolution detected {detected_freqs['freq_detected']} "
                           f"(config {data_raw_freq}, tag freq={detected_freqs['freq_tag']}), "
                           f"special format {filetypeconf['data_special_format']}, missed ids {missed_ids}")

            # Add timezone info
            if not df.index.tzinfo:
                timezone_offset_to_utc_hours = int(filetypeconf['data_timestamp_timezone_offset_to_utc_hours'])
                df.index = add_timezone_to_timestamp(timezone_offset_to_utc_hours=timezone_offset_to_utc_hours,
                                                     timestamp_index=df.index)

            numvars = len(df.columns)
            counter = 0
            newvar = {}

            # Report 3-1: every column of the file, also empty ones, before rawfuncs add columns.
            # Not for -ICOSSEQ-: its columns are built from the data, not the names in the file.
            if filetypeconf['data_special_format'] != '-ICOSSEQ-':
                for var in df.columns:
                    _values = df[var]
                    self._column_rows.append(dict(config_filetype=config_filetype, raw_varname=var[0],
                                                  raw_units=var[1], filename=filename,
                                                  n_values=int(_values.count()),
                                                  first_date=_values.first_valid_index(),
                                                  last_date=_values.last_valid_index()))

            # Check if any functions need to be executed on raw data, if yes, execute
            newdata_df, newdata_vars = self._create_rawfunc_vars(df=df, data_vars=data_vars)

            # Check for already existing columns in df
            # In case rawfunc modified an existing variable, the modified version is
            # using the same column name as the original version. This happens e.g.
            # when a gain is applied via rawfunc. If this is the case, the original
            # version if removed from df before the modified version from newdata_df
            # is added.
            if isinstance(newdata_df, pd.DataFrame):
                existing_cols = df.columns
                new_cols = newdata_df.columns
                if any(i in existing_cols for i in new_cols):
                    for c in new_cols:
                        if c in existing_cols:
                            df = df.drop(c, axis=1, inplace=False)
                filestats['rawfunc'] += len(new_cols)
                # Add new variables calculated with rawfuncs to main dataframe
                df = pd.concat([df, newdata_df], axis=1).copy()
                df = df.sort_index(axis=0, inplace=False)
                df = df.sort_index(axis=1, inplace=False)
                data_vars = {**data_vars, **newdata_vars}  # Merge two dicts

            # Loop over variables
            empty_vars = []  # Variables without data in this dataframe
            for var in df.columns.to_list():
                counter += 1
                isavailable = self._check_if_vardata_available(series=df[var])
                if not isavailable:
                    filestats['empty'] += 1
                    empty_vars.append(var[0])
                    continue

                # Collect varinfo
                newvar = self.create_varentry(
                    rawvar=var,
                    data_vars=data_vars,
                    filetypeconf=filetypeconf,
                    config_filetype=config_filetype,
                    to_bucket=db_bucket,
                    data_raw_freq=data_raw_freq,
                    freq=cur_filedata_details['freq_tag'],  # Stable value, see _detect_frequency
                    first_date=df[var].index[0],
                    last_date=df[var].index[-1]
                )

                if newvar['greenlit']:
                    # Initiate dataframe that will collect data and tags for current var

                    # Depending on the format of the file (regular or one of the
                    # special formats), the columns that contains the data for the
                    # current var has to be addressed differently:
                    #   - Regular formats have original varnames ('raw_varname') and
                    #     original units ('raw_units') in df.
                    #   - Special formats have *renamed* varnames ('field') and
                    #     original units ('raw_units') in df.
                    varcol = 'raw_varname' if not filetypeconf['data_special_format'] == '-ICOSSEQ-' else 'field'
                    varcol = (newvar[varcol], newvar['raw_units'])  # Column name to access var in df
                    # The column as a series, without a copy: multiply() and add() return
                    # new series, df is not changed (issue #45)
                    vardata = df[varcol]
                    varindex = vardata.index

                    # Apply gain (gain = 1 (float) if no gain is specified in filetype settings)
                    # and add offset (offset = 0 if no offset is specified in filetype settings).
                    # Always, also for 1 and 0: this makes the field float64 (see CLAUDE.md).
                    # A gain/offset series from a rawfunc is aligned to the data like a
                    # column assignment (df[col] = series) did before.
                    vardata = _align_like_setitem(vardata.multiply(newvar['gain']), varindex)
                    vardata = _align_like_setitem(vardata.add(newvar['offset']), varindex)

                    # Ignore data after the datetime given for `ignore_after`, and data in the
                    # period given for `ignore_between`. Both are applied if both are set
                    # (before, only `ignore_after` was applied then, issue #23).
                    if newvar['ignore_after'] or newvar['ignore_between']:
                        current_timezone = vardata.index[0].tz

                        if newvar['ignore_after']:
                            lastalloweddate = pd.to_datetime(newvar['ignore_after'], format='%Y-%m-%d %H:%M:%S')
                            lastalloweddate = lastalloweddate.tz_localize(current_timezone)
                            vardata = vardata.loc[vardata.index <= lastalloweddate]

                        if newvar['ignore_between'] and not vardata.empty:
                            firstignoreddate = pd.to_datetime(newvar['ignore_between'][0], format='%Y-%m-%d %H:%M:%S')
                            lastignoreddate = pd.to_datetime(newvar['ignore_between'][1], format='%Y-%m-%d %H:%M:%S')
                            firstignoreddate = firstignoreddate.tz_localize(current_timezone)
                            lastignoreddate = lastignoreddate.tz_localize(current_timezone)
                            mask = (vardata.index >= firstignoreddate) & (vardata.index <= lastignoreddate)
                            if mask.any():
                                vardata = vardata.loc[~mask]

                    # Remove empty rows (no copy if there are none)
                    if vardata.hasnans:
                        vardata = vardata.dropna()

                    # Log file only: one line per variable
                    _action = "upload" if self.ingest else "dry run, not uploaded"
                    self.log.debug(f"{ftag} var {counter}/{numvars} {_action}: {newvar['raw_varname']} -> "
                                   f"{newvar['field']} [{newvar['units']}] measurement={newvar['measurement']} "
                                   f"n={len(vardata)} bucket={newvar['db_bucket']}")
                    if newvar['units'] == '-not-defined-':
                        # For report 3-2: which unit is missing in units.yaml, and where
                        # it comes from (filetype config or file header)
                        _unit, _source = unitsreport.missing_unit_of_var(
                            data_vars=data_vars, raw_varname=newvar['raw_varname'], raw_units=newvar['raw_units'])
                        self.units_missing.append(dict(
                            site=self.site, datatype=self.datatype, filegroup=self.filegroup,
                            filetype=config_filetype, raw_varname=newvar['raw_varname'], field=newvar['field'],
                            measurement=newvar['measurement'], unit=_unit, source=_source, filename=filename,
                            first_date=vardata.index[0] if len(vardata) else None,
                            last_date=vardata.index[-1] if len(vardata) else None))

                    if self.ingest:
                        # Write to db as line protocol (issue #39), one line per value. The
                        # 'field' ('_field' in influxdb) is also stored as tag 'varname'.
                        # Some tags in newvar are complete series, e.g. gain from a rawfunc.
                        tagvalues = {tag: newvar[tag] for tag in tags}
                        tagvalues['varname'] = newvar['field']
                        lines = _line_protocol(measurement=newvar['measurement'], field=newvar['field'],
                                               values=vardata, tagvalues=tagvalues)
                        # The batching write api sends each line as one item; the callbacks
                        # count lines (_count_points) to check later that all were written.
                        if lines:
                            self._wait_for_writes()
                            with self._write_lock:
                                self.writes['points_sent'] += len(lines)
                            write_api.write(newvar['db_bucket'], record=lines, write_precision='s')
                            self._sent.add(newvar['db_bucket'], lines, vardata.index,
                                           per_row_tags=any(isinstance(v, pd.Series) for v in tagvalues.values()))
                    filestats['uploaded'] += 1
                    n_values = len(vardata)
                else:
                    # Not listed in the log, see report 3-1_*_varscanner_vars_coverage.csv
                    filestats['not_greenlit'] += 1
                    n_values = int(df[var].count())

                # Collect variable info (reports 3-*), with the file it is from
                self._varscanner_rows.append(dict(newvar, filename=filename, n_values=n_values))

            if empty_vars:
                self.log.debug(f"{ftag} {len(empty_vars)} variables without data, not uploaded: "
                               f"{', '.join(str(v) for v in empty_vars)}")
            self.log.debug(f"{ftag} Finished dataframe #{df_ix + 1} of {cur_filedata_details['n_dataframes']} "
                           f"of file {filename} (bucket {db_bucket}).")

        return filestats

    def _create_rawfunc_vars(self, df, data_vars):
        # Check if any raw data variables are calculated or corrected with a *rawfunc* function
        newdata_df = None
        newdata_vars = None
        rawfunc_cols = self._search_rawfunc_vars(data_vars_dict=data_vars.items())
        # Check which rawfunc columns are available
        rawfunc_cols = [col for col in rawfunc_cols if col in df.columns] if rawfunc_cols else None

        if rawfunc_cols:
            rawfunc_df = df[rawfunc_cols].copy()

            if not rawfunc_df.empty:
                # Apply functions to raw data and update metadata
                newdata_df, newdata_vars = self._execute_rawfuncs(
                    rawfunc_df=rawfunc_df,
                    data_vars=data_vars)
                _new = newdata_df.columns.tolist() if newdata_df is not None else []
                self.log.debug(f"Executed rawfuncs on columns {rawfunc_cols}, "
                               f"new or corrected columns: {_new}")
        return newdata_df, newdata_vars

    def create_varentry(self, rawvar, data_vars, filetypeconf, config_filetype, to_bucket,
                        data_raw_freq, freq, first_date, last_date):
        """Loop through variables in file and collect info for each var

        Collects the following varinfo:
            - raw_varname, raw_units
            - config_filetype, filetypeconf
            - measurement, field, varname (= same as field), units
            - hpos, vpos, repl
            - first date, last date

        """

        assigned_units = None
        gain = None
        offset = None
        is_greenlit = False
        rawfunc = False
        ignore_after = False
        ignore_between = False
        parse_pos_indices = False

        # Collect varinfo as tags in dict
        newvar = dict(
            site=self.site.upper(),
            config_filetype=config_filetype,
            filegroup=filetypeconf['filegroup'],
            data_version=filetypeconf['data_version'],
            db_bucket=to_bucket,
            data_raw_freq=data_raw_freq,
            freq=freq,
            raw_units=rawvar[1],
            raw_varname='',
            measurement='',  # Not a tag, stored as _measurement in database
            field='',  # Not a tag, stored as _field in database
            varname='',  # Same as field, but is stored additionally as tag so the varname can be accessed via tags
            units='',
            hpos='',
            vpos='',
            repl='',
            gain='',
            offset='',
            greenlit='',  # Stored but not used as database tag
            first_date=first_date,  # Stored but not used as database tag
            last_date=last_date,  # Stored but not used as database tag
            rawfunc=''  # Stored but not used as database tag
        )

        # Get var settings from configuration
        if rawvar[0] in data_vars.keys():
            # Variable name in file data is the same as given in settings
            (newvar, assigned_units, gain, is_greenlit, ignore_after,
             rawfunc, offset, ignore_between, parse_pos_indices) = \
                self._match_exact_name(newvar=newvar, rawvar=rawvar, data_vars=data_vars)

        elif filetypeconf['data_special_format'] == '-ICOSSEQ-':
            # If rawvar is *not* given with the exact name in data_vars
            #
            # This is the case with e.g. ICOSSEQ files that store measurements
            # at different heights in different rows (instead of different
            # columns). In such case, the file is converted so that each
            # different height is in its separate column. That means that
            # the rawvar names for each column are generated dynamically
            # from info in the file and that therefore the rawvar cannot
            # be given with the *exact* name in the config file.

            # Assigned units from config file and measurement
            for dv in data_vars:
                if rawvar[0].startswith(dv):
                    newvar['raw_varname'] = f"{dv}"
                    newvar['measurement'] = data_vars[dv]['measurement']
                    newvar['field'] = rawvar[0]  # Already correct name
                    assigned_units = data_vars[dv]['units']

                    # Gain from config file if provided, else set to 1 (float)
                    # Float is used because if the gain is specifically given it is typically
                    # a float and then the complete series becomes float.
                    gain = data_vars[dv]['gain'] \
                        if 'gain' in data_vars[dv] else float(1)

                    # Offset from config file if provided, else set to 0 (float)
                    # Float is used because if an offset is specifically given it can be
                    # a float and then the complete series becomes float.
                    offset = data_vars[dv]['offset'] \
                        if 'offset' in data_vars[dv] else float(0)

                    # ignore_after date from config file, else set to None
                    if 'ignore_after' in data_vars[dv]:
                        ignore_after = data_vars[dv]['ignore_after']
                    else:
                        ignore_after = False

                    # ignore_between date from config file, else set to None
                    if 'ignore_between' in data_vars[dv]:
                        ignore_between = data_vars[dv]['ignore_between']
                    else:
                        ignore_between = False

                    # Indicate that var was found in config file
                    is_greenlit = True
                    break
        else:
            pass

        if not is_greenlit:
            # If script arrives here, no valid entry for current var
            # was found in the config file
            _varinfo_not_greenlit = dict(raw_varname=rawvar[0],
                                         measurement='-not-greenlit-',
                                         field='-not-greenlit-',
                                         varname='-not-greenlit-',
                                         units='-not-greenlit-',
                                         hpos='-not-greenlit-',
                                         vpos='-not-greenlit-',
                                         repl='-not-greenlit-',
                                         gain='-not-greenlit-',
                                         offset='-not-greenlit-')
            for k in _varinfo_not_greenlit.keys():
                newvar[k] = _varinfo_not_greenlit[k]
            newvar['greenlit'] = False
            return newvar

        newvar['greenlit'] = True

        # Naming convention: units
        newvar['units'] = self._get_units_naming_convention(
            raw_units=newvar['raw_units'],
            assigned_units=assigned_units,
            conf_unitmapper=self.conf_unitmapper)

        # Position indices from field (the name of the variable)
        # For e.g. eddy covariance variables the indices are not
        # given in the yaml filetype settings, leave empty
        newvar['hpos'] = '-not-given-'
        newvar['vpos'] = '-not-given-'
        newvar['repl'] = '-not-given-'
        # The key 'data_vars_parse_pos_indices' is in relation to all
        # variables in the file, while the boolean 'parse_pos_indices'
        # is only for the current variable.
        if filetypeconf['data_vars_parse_pos_indices'] or parse_pos_indices:
            parts = str(newvar['field']).split('_')
            if len(parts) >= 3:
                newvar['hpos'], newvar['vpos'], newvar['repl'] = parts[-3:]
            else:
                # Fewer than three '_' parts: no positions, the tags stay '-not-given-'.
                # Normal for e.g. RECORD or TIMESTAMP, but also a sign of a typo in the
                # field name. Log file only, it would be on the console in every cron run
                # (before: a bare 'except: pass', issue #32).
                self.log.debug(f"No position indices in field '{newvar['field']}' (raw variable "
                               f"'{newvar['raw_varname']}'): expected <name>_<hpos>_<vpos>_<repl>, "
                               f"hpos/vpos/repl stay -not-given-")

        newvar['varname'] = newvar['field']
        newvar['gain'] = gain
        newvar['offset'] = offset
        newvar['ignore_after'] = ignore_after if ignore_after else False
        newvar['ignore_between'] = ignore_between if ignore_between else False
        newvar['rawfunc'] = rawfunc if rawfunc else False

        return newvar

    @staticmethod
    def _get_varname_naming_convention(raw_varname, data_vars) -> str:
        """Map standarized naming convention varname to raw varname, stored as *field* in db

        Only called for variables in data_vars (greenlit), the others are handled before.
        """
        return data_vars[raw_varname]['field'] if data_vars[raw_varname]['field'] else raw_varname

    @staticmethod
    def _get_units_naming_convention(conf_unitmapper, raw_units, assigned_units) -> str:
        """Map standarized naming convention units to raw units
        - Assigned units are prioritized over units found in the file
        - Variables that do not have units in file will use assigned units
        """
        if assigned_units:
            raw_units = assigned_units
        if raw_units in conf_unitmapper:
            # Only map if given
            units = conf_unitmapper[raw_units] if conf_unitmapper[raw_units] else raw_units
        else:
            units = '-not-defined-'
        return units

    def _match_exact_name(self, newvar, rawvar, data_vars):
        """Match variable name from data with variable name from settings ('data_vars')"""
        # If rawvar is given as variable in data_vars
        newvar['raw_varname'] = rawvar[0]
        newvar['measurement'] = data_vars[rawvar[0]]['measurement']

        # Naming convention: variable name
        newvar['field'] = self._get_varname_naming_convention(raw_varname=newvar['raw_varname'], data_vars=data_vars)

        # Assigned units from config file
        assigned_units = data_vars[rawvar[0]]['units']

        # Gain from config file if provided, else set to 1 (float)
        # Float is used because if the gain is specifically given it is typically
        # a float and then the complete series becomes float.
        gain = data_vars[rawvar[0]]['gain'] \
            if 'gain' in data_vars[rawvar[0]] else float(1)

        # Some data files contain variables that have position information
        # for some but not all variables in the file. In these cases, the
        # config setting 'parse_pos_indices' can be set, the position indices
        # will then be parsed from the respective (field) variable names.
        if 'parse_pos_indices' in data_vars[rawvar[0]]:
            parse_pos_indices = data_vars[rawvar[0]]['parse_pos_indices']
            if not isinstance(parse_pos_indices, bool):
                raise ValueError('parse_pos_indices must be a boolean value')
        else:
            parse_pos_indices = False

        # Offset from config file if provided, else set to 0 (float)
        # Float is used because if an offset is specifically given it can be
        # a float and then the complete series becomes float.
        offset = data_vars[rawvar[0]]['offset'] \
            if 'offset' in data_vars[rawvar[0]] else float(0)

        # ignore_after date from config file, else set to None
        if 'ignore_after' in data_vars[rawvar[0]]:
            ignore_after = data_vars[rawvar[0]]['ignore_after']
        else:
            ignore_after = False

        # ignore_between date from config file, else set to None
        if 'ignore_between' in data_vars[rawvar[0]]:
            ignore_between = data_vars[rawvar[0]]['ignore_between']
        else:
            ignore_between = False

        # Indicate that var was found in config file
        is_greenlit = True

        rawfunc = data_vars[rawvar[0]]['rawfunc'] if 'rawfunc' in data_vars[rawvar[0]] else False

        return (newvar, assigned_units, gain, is_greenlit, ignore_after,
                rawfunc, offset, ignore_between, parse_pos_indices)

    def _check_if_vardata_available(self, series: pd.Series) -> bool:
        return bool(series.notna().any())  # Same as 'not series.dropna().empty', without a copy

    def _detect_frequency(self, df, data_raw_freq) -> dict:
        # Skipped (detect_freq=False, dry runs only): the config value is used as tag, no
        # mismatch check
        if not self.detect_freq:
            return {'freq_detected': '-skipped-', 'freq_tag': data_raw_freq, 'freq_unstable': True,
                    'freq_match': '-skipped-', 'freqfrom_full': '-skipped-',
                    'freqfrom_timedelta': '-skipped-', 'freqfrom_progressive': '-skipped-'}

        # Time resolution cannot be detected for files which
        # contain only one single record.
        if len(df.index) == 1:
            freq_detected = '-only-single-record-'
            freq_match = '-only-single-record-'
            freqfrom_full = '-only-single-record-'
            freqfrom_timedelta = '-only-single-record-'
            freqfrom_progressive = '-only-single-record-'
        else:
            f = DetectFrequency(index=df.index, verbose=False)
            freq_detected = f.freq
            freq_match = True if f.freq == data_raw_freq else False
            freqfrom_full = f.freqfrom_full
            freqfrom_timedelta = f.freqfrom_timedelta
            freqfrom_progressive = f.freqfrom_progressive

        # Value of the 'freq' tag in the database. It must be the same for every upload of
        # the same data, otherwise InfluxDB stores a second series with the same timestamps
        # (issue #14). Detection fails for short files (e.g. a logger file uploaded by cron
        # while it has only a few rows: 'irregular' or '-only-single-record-'), so then
        # the time resolution from the filetype config is used.
        freq_unstable = freq_detected in (None, 'irregular', '-only-single-record-')
        freq_tag = data_raw_freq if freq_unstable else freq_detected

        return {'freq_detected': freq_detected,
                'freq_tag': freq_tag,
                'freq_unstable': freq_unstable,
                'freq_match': freq_match,
                'freqfrom_full': freqfrom_full,
                'freqfrom_timedelta': freqfrom_timedelta,
                'freqfrom_progressive': freqfrom_progressive}

    def _format_special_formats(self, file_df, filetypeconf, config_filetype):
        # Convert special data structures
        missed_ids = '-not-relevant-'
        if filetypeconf['data_special_format'] == '-ICOSSEQ-':
            file_df = special_format_icosseq(df=file_df, filetype=config_filetype)
        elif filetypeconf['data_special_format'] == '-ALTERNATING-':

            goodrows_ids = filetypeconf['data_keep_good_rows'][1:]

            # Scan data to detect potentially unknown IDs that identify data rows.
            missed_ids = self._check_special_format_alternating_missed_ids(file_df=file_df,
                                                                           goodrows_ids=goodrows_ids)

            file_df = special_format_alternating(data_df=file_df,
                                                 goodrows_col=filetypeconf['data_keep_good_rows'][0],
                                                 goodrows_ids=goodrows_ids,
                                                 filetypeconf=filetypeconf)  # Returns two dataframes in list

        # Return as list to be consistent, -ALTERNATING- creates a list of two dataframes
        file_df = [file_df] if not isinstance(file_df, list) else file_df
        return file_df, missed_ids

    def _format_data(self, df, filetypeconf) -> tuple[pd.DataFrame, dict]:
        """Clean one dataframe, return it and the counts of what was removed (issue #22)

        Counts: rows with a timestamp that occurs more than once (the last row is kept),
        rows removed by 'data_remove_bad_rows', and values that were not numbers and became
        NaN (per column, see _to_numeric).
        """

        # Sort index of collected data
        df = sort_timestamp(df=df)

        # Remove duplicate entries (same timestamp)
        n_rows = len(df.index)
        df = remove_index_duplicates(data=df, keep='last')
        rows_duplicate_timestamp = n_rows - len(df.index)

        # Make all data numeric (float64), values that are not numbers become NaN
        df, not_numeric = self._to_numeric(df=df)

        # Remove bad data rows
        badrows_col = None if not filetypeconf['data_remove_bad_rows'] \
            else filetypeconf['data_remove_bad_rows'][0]  # Col used to identify rows w/ bad data
        badrows_ids = None if not filetypeconf['data_remove_bad_rows'] \
            else filetypeconf['data_remove_bad_rows'][1:]  # ID(s) used to identify rows w/ bad data
        n_rows = len(df.index)
        if badrows_ids:
            df = remove_bad_data_rows(df=df, badrows_col=badrows_col, badrows_ids=badrows_ids)
        rows_bad_removed = n_rows - len(df.index)

        # Sanitize data, replace inf/-inf with np.nan
        df = sanitize_data(df)

        # Remove original datetime columns that were used to build the timestamp index
        df = remove_orig_timestamp_cols(df=df)

        # Columns
        # df = df.sort_index(axis=1, inplace=False)  # lexsort for better performance
        df = add_units_row(df=df)
        df = rename_unnamed_units(df=df)
        df = combine_duplicate_cols(df=df)
        df = remove_unnamed_cols(df=df)

        cleanstats = dict(rows_duplicate_timestamp=rows_duplicate_timestamp,
                          rows_bad_removed=rows_bad_removed,
                          values_not_numeric=sum(not_numeric.values()),
                          not_numeric_per_column=not_numeric)
        return df, cleanstats

    def _readfile(self, filepath, config_filetype, filetypeconf) -> tuple[pd.DataFrame, dict]:
        """Read one data file, return the data and the read counts (rows read, lines
        skipped by pandas, rows with a missing or invalid timestamp)"""
        self.log.debug(f"Reading file {filepath} with filetype {config_filetype} ...")
        reader = FileTypeReader(filepath=filepath,
                                filetype=config_filetype,
                                filetypeconf=filetypeconf,
                                nrows=self.nrows,
                                logger=self.log)
        file_df = reader.get_data()
        self.log.debug(f"Read {file_df.shape[0]} rows and {file_df.shape[1]} columns.")

        return file_df, reader.get_read_stats()

    @staticmethod
    def _to_numeric(df) -> tuple[pd.DataFrame, dict]:
        """Make sure all data are numeric (float64), values that are not numbers become NaN

        Columns that can be converted directly are converted with astype(float). Columns
        with text (e.g. a few garbled values) are converted with one vectorized
        pd.to_numeric per column; before, pd.to_numeric was called once per cell, which
        was about 30x slower (issue #42).

        Returns the data and, per column, the number of values that were not numbers and
        became NaN (issue #22). Only columns with text can have such values. The original
        date/time columns (removed later, see remove_orig_timestamp_cols) are not counted.
        """
        not_numeric = {}
        for col in df.columns:
            try:
                df[col] = df[col].astype(float)
            except (ValueError, TypeError):
                before = int(np.count_nonzero(df[col].notna().to_numpy()))
                df[col] = pd.to_numeric(df[col], errors='coerce').astype(float)
                lost = before - int(np.count_nonzero(df[col].notna().to_numpy()))
                if lost and col not in ORIG_TIMESTAMP_COLS:
                    not_numeric[col] = not_numeric.get(col, 0) + lost
        return df, not_numeric

    @staticmethod
    def _check_special_format_alternating_missed_ids(file_df, goodrows_ids) -> str:
        """Check if there are IDs that were not defined in the filetype config

        In case of special format -ALTERNATING-, there can be multiple integer IDs
        at the start of each data record, this method checks if there are any new and
        undefined IDs.

        goodrows_ids can be given like this: [ [ 103, 104, 105 ], [ 203, 204, 205 ] ]
        or as simple list: goodrows_ids can be given like this: [ 103, 203 ]
        """
        available_ids = file_df['ID'].dropna().unique().tolist()
        # missed_ids = []
        # available_ids = [103,203,204,999,6,5,4,5,3,2,1,5,6,5]
        if all(isinstance(n, int) for n in goodrows_ids):
            # IDs are provided as list of integers
            goodrows_ids_flat = goodrows_ids
        else:
            # IDs are provided as list of lists
            goodrows_ids_flat = list(chain.from_iterable(goodrows_ids))
        missed_ids = [x for x in available_ids if x not in goodrows_ids_flat]
        missed_ids = 'all IDs defined' if len(missed_ids) == 0 else missed_ids
        return str(missed_ids)

    def _check_filesize_zero(self, filesize, filepath):
        """Skip files w/ filesize zero."""
        # TODO HIER WEITER GZIP uncompressed filesize 0

        if filesize == 0:
            self.log.debug(f"Skipping file {filepath} because its file size is 0.")
            return False
        else:
            return True

    def _check_filetype_allowed(self, config_filetype) -> bool:
        """Check if filetype is allowed for varscanner: a filetype is ignored when its name ends
        in '-IGNORE' (the only switch since issue #48)."""
        if str(config_filetype).endswith('-IGNORE'):
            self.log.debug(f"Ignoring filetype {config_filetype}: name ends in -IGNORE.")
            return False
        else:
            return True

    def _execute_rawfuncs(self, rawfunc_df, data_vars) -> tuple[DataFrame, dict]:
        """Execute raw data functions defined in the config file, for each variable

        For example, for each Theta variable, assign the naming convention name SDP
        and then use SDP to calculate SWC.
        """
        newdata_df = pd.DataFrame()
        newdata_vars = {}

        # Some variables can be skipped during the loop, e.g., when v1
        # is calculated as v1 = v2 + v3, then only v2 OR v3 need to be
        # considered during looping. It does not matter if the loop finds
        # v2 or v3 first, the respective other variable is part of the
        # equation.
        skipcols = []

        for rfcol in rawfunc_df.columns:
            if rfcol in skipcols:
                continue

            rawfunc = data_vars[rfcol[0]]['rawfunc']
            field = data_vars[rfcol[0]]['field']  # Field follows naming convention
            new_series = None
            new_series_meta = None

            if rawfunc[0] == 'apply_gain_between_dates':
                # Replaces existing series of selected variable
                # Example from configs:
                # rawfunc: [ apply_gain_between_dates, "2010-03-31 10:30:00", "2010-07-28 09:30:00", 1.0115667782544568 ]
                # Important: new_series is the same as series, only the metadata are changed (gain)
                new_gain = float(rawfunc[3])
                series = rawfunc_df[rfcol].copy()
                skipcols.append(rfcol)
                regular_gain = data_vars[rfcol[0]].get('gain', float(1))  # Default as in _match_exact_name
                new_series, complete_gain_series \
                    = common.apply_gain_between_dates(series=series,
                                                      new_gain=new_gain,
                                                      regular_gain=regular_gain,
                                                      start=str(rawfunc[1]),
                                                      stop=str(rawfunc[2]))
                new_series_meta = data_vars[rfcol[0]].copy()

                # In this case the gain is stored as a complete series of gain values,
                # which is later directly used as tag
                new_series_meta['gain'] = complete_gain_series

                new_series_meta['rawfunc'] = (f"apply_gain_between_dates, calculated by applying gain {new_gain} "
                                              f"to {rfcol} between {rawfunc[1]} and {rawfunc[2]}, "
                                              f"replacing the original measurement")

            elif rawfunc[0] == 'add_offset_between_dates':
                # Replaces existing series of selected variable
                # Example from configs:
                # rawfunc: [ add_offset_between_dates, "2018-11-04 17:59:00", "2018-12-20 10:33:00", 52 ]
                # Important: new_series is the same as series, only the metadata are changed (offset)
                new_offset = float(rawfunc[3])
                series = rawfunc_df[rfcol].copy()
                skipcols.append(rfcol)
                regular_offset = data_vars[rfcol[0]].get('offset', float(0))  # Default as in _match_exact_name
                new_series, complete_offset_series \
                    = common.add_offset_between_dates(series=series,
                                                      new_offset=new_offset,
                                                      regular_offset=regular_offset,
                                                      start=str(rawfunc[1]),
                                                      stop=str(rawfunc[2]))
                new_series_meta = data_vars[rfcol[0]].copy()

                # In this case the gain is stored as a complete series of gain values,
                # which is later directly used as tag
                new_series_meta['offset'] = complete_offset_series

                new_series_meta['rawfunc'] = (f"add_offset_between_dates, calculated by adding offset {new_offset} "
                                              f"to {rfcol} between {rawfunc[1]} and {rawfunc[2]}, "
                                              f"replacing the original measurement")

            elif rawfunc[0] == 'correct_o2':
                # Replaces existing series of O2 measurement
                # Example from configs:
                # rawfunc: [ correct_o2, O2_GF4_0x1_1_Avg, TO2_GF4_0x1_1_Avg ]
                collist = rawfunc_df.columns.get_level_values(0).to_list()
                kwargs = dict(collist=collist, rawfunc_df=rawfunc_df, skipcols=skipcols)
                o2, skipcols = self._extract_skip_columns(col=rawfunc[1], **kwargs)
                o2_temperature, skipcols = self._extract_skip_columns(col=rawfunc[2], **kwargs)
                o2 = self._scale_rawfunc_input(series=o2, settings=data_vars[rawfunc[1]])
                o2_temperature = self._scale_rawfunc_input(series=o2_temperature, settings=data_vars[rawfunc[2]])
                if self.site == 'ch-cha':
                    new_series = ch_cha.correct_o2(o2=o2, o2_temperature=o2_temperature)
                else:
                    raise ValueError(f"rawfunc correct_o2 (variable {rawfunc[1]}) is only defined for "
                                     f"site ch-cha, not for {self.site}")
                new_series_meta = self._derived_meta(data_vars[rawfunc[1]])
                new_series_meta['measurement'] = "_SD" if "_SD_" in new_series_meta['field'] else "O2"
                new_series_meta['units'] = "%"
                new_series_meta['rawfunc'] = (f"correct_o2, calculated from {o2.name[0]} and {o2_temperature.name[0]}, "
                                              f"replacing the original O2 measurement {rawfunc[1]}, site-specific")

            elif rawfunc[0] == 'calc_lw':
                # Creates new variable
                # Example from configs:
                # rawfunc: [ calc_lw, PT100_2_AVG, LWin_2_AVG, LW_IN_T1_2_1 ]
                collist = rawfunc_df.columns.get_level_values(0).to_list()
                kwargs = dict(collist=collist, rawfunc_df=rawfunc_df, skipcols=skipcols)
                temperature, skipcols = self._extract_skip_columns(col=rawfunc[1], **kwargs)
                lw_in_raw, skipcols = self._extract_skip_columns(col=rawfunc[2], **kwargs)
                temperature = self._scale_rawfunc_input(series=temperature, settings=data_vars[rawfunc[1]])
                lw_in_raw = self._scale_rawfunc_input(series=lw_in_raw, settings=data_vars[rawfunc[2]])
                new_series = common.calc_lwin(temperature=temperature, lwinraw=lw_in_raw)
                new_series.name = (rawfunc[3], 'W m-2')
                new_series_meta = self._derived_meta(data_vars[rawfunc[2]])
                new_series_meta['field'] = rawfunc[3]
                new_series_meta['measurement'] = "_SD" if "_SD_" in rawfunc[3] else "LW"
                new_series_meta['units'] = "W m-2"
                new_series_meta['rawfunc'] = f"calc_lw, calculated from {lw_in_raw.name[0]} and {temperature.name[0]}"

            elif str(rawfunc[0]).startswith('calc_swc'):
                # Creates new variable SWC from SDP (Theta) measurements
                # Example from configs
                # rawfunc: [ calc_swc ]
                series = rawfunc_df[rfcol].copy()
                if series.dropna().empty:
                    continue
                series.name = (field, series.name[1])  # Use name according to naming convention, needed as tuple
                parts = series.name[0].split('_')
                try:
                    depth = float(parts[-2])
                except (ValueError, IndexError):
                    # The depth is the vertical position in the field name, e.g. SDP_GF1_0.05_1.
                    # Before, SWC was skipped here without a message (issue #21).
                    self.log.warning(f"rawfunc {rawfunc[0]}: SWC not calculated for {rfcol[0]}, the depth "
                                     f"cannot be read from field {field} (expected <name>_<hpos>_<depth>_<repl>)")
                    continue
                series = self._scale_rawfunc_input(series=series, settings=data_vars[rfcol[0]])
                if self.site == 'ch-fru':
                    new_series = ch_fru.calc_swc_from_sdp(series=series, depth=depth)
                elif self.site == 'ch-cha':
                    # For CHA, also SDP is calculated, but new_series is SWC
                    new_series, sdp = ch_cha.calc_swc_from_sdp(series=series, depth=depth)

                    if rawfunc[0] == 'calc_swc_sdp':
                        # SDP has to added in this extra step, because it is the secondary variable
                        # that is calculated:
                        sdp_meta = self._derived_meta(data_vars[rfcol[0]])
                        sdp_meta['measurement'] = "_SD" if "_SD_" in sdp.name[0] else "SDP"
                        sdp_meta['field'] = sdp.name[0]
                        sdp_meta['units'] = "unitless"
                        sdp_meta['rawfunc'] = "calc_swc, calculated from Theta, site-specific"
                        newdata_df[sdp.name] = sdp
                        newdata_vars[sdp.name[0]] = sdp_meta  # Copied metadata from base variable
                else:
                    raise ValueError(f"rawfunc {rawfunc[0]} (variable {rfcol[0]}) is only defined for "
                                     f"sites ch-cha and ch-fru, not for {self.site}")

                # The SWC name is the field with SDP replaced by SWC. Without SDP in the field
                # name, SWC would silently replace the input variable (issue #21).
                if new_series.name[0] == field:
                    raise ValueError(f"rawfunc {rawfunc[0]}: field {field} of {rfcol[0]} must contain "
                                     f"'SDP' (the SWC variable is named by replacing it with 'SWC')")

                # SWC is new_series
                new_series_meta = self._derived_meta(data_vars[rfcol[0]])
                new_series_meta['measurement'] = "_SD" if "_SD_" in new_series.name[0] else "SWC"
                new_series_meta['field'] = new_series.name[0]
                new_series_meta['units'] = "%"
                new_series_meta['rawfunc'] = "calc_swc, calculated from SDP/Theta, site-specific"

            else:
                raise ValueError(f"Unknown rawfunc {rawfunc[0]} for variable {rfcol[0]}")

            newdata_df[new_series.name] = new_series
            newdata_vars[new_series.name[0]] = new_series_meta  # Copied metadata from base variable

        # No new or corrected variables, e.g. all skipped because they had no data or no
        # depth (before, MultiIndex.from_tuples failed on the empty list and the file failed)
        if newdata_df.columns.empty:
            return None, None

        # Restore columns MultiIndex
        newdata_df.columns = pd.MultiIndex.from_tuples(newdata_df.columns)

        return newdata_df, newdata_vars

    @staticmethod
    def _scale_rawfunc_input(series: pd.Series, settings: dict) -> pd.Series:
        """Apply the gain and offset of a raw variable before it is used in a rawfunc (issue #21)

        A gain or offset in the config calibrates the raw signal, so it must be applied to the
        input of a calculation, not to its result: e.g. LW_IN = sigma*T^4 + gain*LW_IN_RAW, not
        (sigma*T^4 + LW_IN_RAW)*gain. The derived variable then gets gain 1 and offset 0 (see
        _derived_meta). Nothing is done for gain 1 and offset 0, so the values stay exactly
        the same as before.
        """
        gain = settings.get('gain', 1) if isinstance(settings, dict) else 1
        offset = settings.get('offset', 0) if isinstance(settings, dict) else 0
        if gain == 1 and offset == 0:
            return series
        return series.multiply(gain).add(offset)

    @staticmethod
    def _derived_meta(settings: dict) -> dict:
        """Settings for a variable calculated by a rawfunc, copied from its raw variable

        Gain and offset of the raw variable were already applied to the input of the
        calculation (_scale_rawfunc_input), so the derived variable gets gain 1 and offset 0.
        Before, the result was scaled again with the gain/offset of the raw variable.
        float(1)/float(0) are the defaults of _match_exact_name, so the tags are the same as
        before for variables without gain and offset.
        """
        meta = settings.copy()
        meta['gain'] = float(1)
        meta['offset'] = float(0)
        return meta

    @staticmethod
    def _extract_skip_columns(col, collist, rawfunc_df, skipcols):
        col_ix = collist.index(col)
        multiindex_col = rawfunc_df.columns[col_ix]
        series = rawfunc_df[multiindex_col].copy()
        skipcols.append(multiindex_col)
        return series, skipcols

    @staticmethod
    def _search_rawfunc_vars(data_vars_dict: dict) -> list:
        rawfunc_vars = []
        for var, sett in data_vars_dict:
            if 'rawfunc' in sett:
                rawfunc_vars.append(var)
        return rawfunc_vars

    def _set_outdir(self) -> Path:
        """Set the output folder for run results"""
        if self.dir_out:
            return Path(self.dir_out).parent
        # 'mount' runs on gl-calcs, all other access types ('server', 'local') run off-server
        _key = 'out_dataflow_mount' if self.access == 'mount' else 'out_dataflow'
        return Path(self.conf_dirs[_key]) / 'runs'

    def _setdirs(self):
        """Set source dir (raw data) and output dir (results, logs)

        Both are checked before the output folder is created, so that a run that
        cannot work stops with an error (and a non-zero exit code) instead of
        scanning nothing and reporting success.
        """
        dir_out_runs = self._set_outdir()
        dir_source = self._set_source_dir()

        if os.name == 'posix':
            for what, path in [('Source folder', dir_source), ('Output folder', dir_out_runs)]:
                if _is_windows_path(path):
                    raise RunError(f"{what} is a Windows path, which does not work on Linux: {path} "
                                   f"(access '{self.access}'; on gl-calcs use access 'mount')")

        # os.walk() yields nothing for a missing folder, without an error. This happens
        # e.g. when the mount is not available (after a reboot) or the folder name has
        # the wrong case (on Linux), or the year/month folder does not exist (yet).
        if not dir_source.is_dir():
            raise RunError(f"Source folder not found: {dir_source}")

        dir_out_run = self._create_outdir_run(rootdir=dir_out_runs)
        return dir_out_run, dir_source

    def _set_dir_filegroups(self) -> Path:
        """Set folder where filetype settings are stored"""
        dir_filegroups = None
        # Filetypes for raw data are defined separately for each site
        if self.datatype == 'raw':
            dir_filegroups = self.dirconf / 'filegroups' / self.datatype / self.site / self.filegroup
        # Filetypes for processed data are the same across sites
        elif self.datatype == 'processed':
            dir_filegroups = self.dirconf / 'filegroups' / self.datatype / self.filegroup
        return dir_filegroups

    def _read_configs(self) -> tuple[dict, dict, dict, dict]:
        """Get configurations for filegroups, units, directories and database"""
        # Assemble paths to configs
        _dir_filegroups = self._set_dir_filegroups()
        _path_file_unitmapper = self.dirconf / 'units.yaml'
        _path_file_dirs = self.dirconf / 'dirs.yaml'
        _path_file_dbconf = Path(f"{self.dirconf}_secret") / 'dbconf.yaml'
        # Read configs
        # os.walk() in get_conf_filetypes yields nothing for a missing folder, without an
        # error, so check the folder first (e.g. wrong case of the filegroup on Linux).
        if _dir_filegroups is None:
            raise RunError(f"Unknown datatype '{self.datatype}', must be 'raw' or 'processed'.")
        if not _dir_filegroups.is_dir():
            raise RunError(f"Folder with filetype configs not found: {_dir_filegroups} "
                           f"(check site, datatype and filegroup, folder names are case-sensitive on Linux)")
        # Problems in the filetype configs (missing or unknown keys, issue #24) stop the run
        # before any file is read. Skipping only the broken filetype is not safe: its files
        # could then match a more generic filetype and be uploaded with the wrong names.
        try:
            conf_filetypes = get_conf_filetypes(folder=_dir_filegroups)
        except ConfigError as e:
            raise RunError(str(e)) from None
        if not conf_filetypes:
            raise RunError(f"No filetype configs (*.yaml) in {_dir_filegroups}")
        conf_unitmapper = read_configfile(config_file=_path_file_unitmapper)
        conf_dirs = read_configfile(config_file=_path_file_dirs)
        # Database settings only for uploads: a dry run does not connect to the database
        conf_db = read_configfile(config_file=_path_file_dbconf) if self.ingest else None
        return conf_filetypes, conf_unitmapper, conf_dirs, conf_db

    def _create_outdir_run(self, rootdir: Path) -> Path:
        """Create output dir for current run"""
        if self.dir_out:
            path = Path(self.dir_out)
        else:
            path = Path(rootdir) / self.site / self.datatype / self.filegroup / f"{self.run_id}"
        path.mkdir(parents=True, exist_ok=True)
        return path

    def _set_source_dir(self):
        """Set source dir"""
        dir_base = f"{self.datatype}_{self.access}"
        for key in [dir_base] + ([self.site] if self.access != 'local' else []):
            if key not in self.conf_dirs:
                raise RunError(f"'{key}' is not defined in {self.dirconf / 'dirs.yaml'}")

        if self.access == 'local':
            dir_source = Path(self.conf_dirs[dir_base])
        else:
            dir_source = Path(self.conf_dirs[dir_base]) \
                         / Path(self.conf_dirs[self.site]) \
                         / self.filegroup

        if self.year:
            dir_source = dir_source / str(self.year)
            if self.month:
                _month = str(self.month).rjust(2, '0')  # Add leading zeros if necessary
                dir_source = dir_source / _month
        return dir_source

    @staticmethod
    def _get_version() -> str:
        """Version of dataflow

        Installed package (pipx on gl-calcs): from the package metadata, there is no
        pyproject.toml next to the installed code. Run from source: from pyproject.toml,
        the single source of truth for the version.
        """
        try:
            return importlib.metadata.version('dataflow')
        except importlib.metadata.PackageNotFoundError:
            return get_version(__name__, Path(__file__).parent.parent) or 'unknown'

    @staticmethod
    def _get_library_versions() -> str:
        """Python and library versions, the server must use the versions tested with uv.lock"""
        import numpy
        import influxdb_client
        return (f"Python {sys.version.split()[0]}, pandas {pd.__version__}, numpy {numpy.__version__}, "
                f"influxdb-client {influxdb_client.VERSION}")

    def _log_start(self):
        """Run header: short on the console, all settings in the log file"""
        _period = "all years" if not self.year else             (f"{self.year}" if not self.month else f"{self.year}-{str(self.month).zfill(2)}")
        _bucket = "a (test upload)" if self.testupload else f"{self.site}_{self.datatype}"
        _mode = "upload to database" if self.ingest else "DRY RUN, nothing is written to the database"
        if self.scan_only:
            _mode = "SCAN ONLY, no file is read, nothing is written to the database"
        _limits = [f"{k} {v}" for k, v in [('filelimit', self.filelimit), ('newestfiles', self.newestfiles),
                                           ('nrows', self.nrows)] if v]
        self.log.info(f"dataflow {self.version} | {self.started:%Y-%m-%d %H:%M:%S} | "
                      f"{self.site} {self.datatype} {self.filegroup} | {_period}"
                      + (f" | {', '.join(_limits)}" if _limits else ""))
        self.log.info(f"  source:  {self.dir_source}")
        self.log.info(f"  bucket:  {_bucket} | {_mode}")
        self.log.info(f"  output:  {self.dir_out_run}")
        self.log.info(f"  configs: {self.dirconf}")

        # Log file only
        self.log.debug(f"run id: {self.run_id}")
        self.log.debug(f"versions: dataflow {self.version}, {self._get_library_versions()}, "
                       f"{sys.platform}")
        self.log.debug(f"args: site={self.site} datatype={self.datatype} access={self.access} "
                       f"filegroup={self.filegroup} dirconf={self.dirconf} year={self.year} month={self.month} "
                       f"filelimit={self.filelimit} newestfiles={self.newestfiles} nrows={self.nrows} "
                       f"testupload={self.testupload} ingest={self.ingest} "
                       f"scan_only={self.scan_only} detect_freq={self.detect_freq} batch_size={self.batch_size}")
        self._log_filetype_overview()

    def _log_filetype_overview(self):
        """Log file only: available filetypes, in the order they are checked"""
        self.log.debug(f"{len(self.conf_filetypes)} filetypes for {self.site} {self.datatype} {self.filegroup}, "
                       f"in the order they are checked:")
        for ft in self.conf_filetypes.keys():
            ft_start = self.conf_filetypes[ft]['filetype_valid_from']
            ft_end = self.conf_filetypes[ft]['filetype_valid_to']
            _prio = self.conf_filetypes[ft].get('filetype_priority', 0)
            self.log.debug(f"  {ft}: {dt.datetime.strftime(ft_start, '%Y-%m-%d %H:%M')} .. "
                           f"{dt.datetime.strftime(ft_end, '%Y-%m-%d %H:%M')}"
                           + (f", priority {_prio}" if _prio else ""))

    def _log_end(self):
        """Run summary"""
        st = self.stats
        n_files = st['files_done'] + st['files_skipped']
        _secs = time.perf_counter() - self.t_start
        _duration = f"{_secs:.1f} s" if _secs < 120 else f"{_secs / 60:.1f} min"
        _action = "uploaded" if self.ingest else "checked (dry run, not uploaded)"
        n_files += st['files_failed'] + st['files_not_processed']
        _problems = [f"{st[k]} {label}" for k, label in [('files_skipped', 'skipped'), ('files_failed', 'FAILED'),
                                                          ('files_not_processed', 'not processed')] if st[k]]
        self.log.info(f"Done in {_duration}: {st['files_done']} of {n_files} files processed"
                      + (f", {', '.join(_problems)}" if _problems else ""))
        if n_files:
            _vars = [f"{st['uploaded']} {_action}"]
            if st['empty']:
                _vars.append(f"{st['empty']} empty")
            if st['not_greenlit']:
                _vars.append(f"{st['not_greenlit']} not in config (see 3-1_*.csv)")
            self.log.info(f"  variables: {', '.join(_vars)}")
        _lines = unitsreport.summary_lines(self.units_missing_per_unit, ingest=self.ingest)
        if _lines:
            self.log.warning(f"{_lines[0]} see 3-2_*_units_missing.csv")
            for _line in _lines[1:]:
                self.log.warning(_line)
        if st['freq_mismatch']:
            _n = "1 file has" if st['freq_mismatch'] == 1 else f"{st['freq_mismatch']} files have"
            self.log.warning(f"{_n} a time resolution that differs from the filetype config "
                             f"(see 2-0_*.csv)")
        if self.unreadable:
            _n = "1 folder or file" if len(self.unreadable) == 1 else f"{len(self.unreadable)} folders or files"
            self.log.error(f"{_n} could not be read, files in it were not scanned "
                           f"(see 1-4_*_filescanner_unreadable.csv)")
        if self.failed_files:
            _n = "1 file" if len(self.failed_files) == 1 else f"{len(self.failed_files)} files"
            self.log.error(f"{_n} failed (see 4-0_*_failed_files.csv and the log file):")
            for filepath, error in self.failed_files[:10]:
                self.log.error(f"  {Path(filepath).name}: {error}")
            if len(self.failed_files) > 10:
                self.log.error(f"  ... and {len(self.failed_files) - 10} more")
        w = self.writes
        if self.ingest and w['points_sent']:
            self.log.info(f"  database: {w['points_ok']} of {w['points_sent']} points written"
                          + (f", {w['points_failed']} FAILED" if w['points_failed'] else ""))
        c = self.dbcheck
        if c['error']:
            self.log.error(f"Database check failed: {c['error']}")
        elif c['ran'] and c['points_missing']:
            self.log.error(f"Database check: {c['points_missing']} points of {c['series_missing']} series are "
                           f"NOT in the database (see 4-1_*_db_check.csv)")
        elif c['ran']:
            self.log.info(f"  database check: all {c['points']} points of {c['series']} series found")
        if w['points_failed']:
            _b = "1 batch" if w['batches_failed'] == 1 else f"{w['batches_failed']} batches"
            self.log.error(f"Database writes failed ({_b}), "
                           f"first error: {w['errors'][0] if w['errors'] else 'points not confirmed'}")
        self.log.info(f"  reports and log: {self.dir_out_run}")
        _meaning = {EXIT_OK: "ok", EXIT_PARTIAL: "finished with errors", EXIT_CANNOT_RUN: "run stopped"}
        _line = f"Exit code {self.exit_code} ({_meaning.get(self.exit_code, '?')})"
        self.log.info(_line) if self.exit_code == EXIT_OK else self.log.error(_line)

    # # PageBuilder: build HTML page
    # PageBuilderMeasurements(site=site,
    #                         measurement=measurement,
    #                         template='site_from_df_html.html',
    #                         filescanner_df=filescanner_df,
    #                         varscanner_df=varscanner_df).build()

    # FileIngest(filescanner_df=filescanner_df)

    # DataQuery(bucket='TEST-CH-DAV (RAW)',
    #           measurement='10_meteo_test',
    #           cols=['LW_IN_T1_35_1', 'SW_IN_T1_35_1'])

    # # Alternative: run with configured run file
    # runconfs = filereader.config(config_file='configs/run/run.yaml')
    # for r in runconfs:
    #     run(site=runconfs[r]['site'],
    #         measurement=runconfs[r]['measurement'],
    #         basedir=Path(runconfs[r]['basedir']),
    #         file_limit=runconfs[r]['file_limit'])

    # # todo index.html for site measurements
    # PageBuilderSiteIndex(site='CH-DAV', template='site_index.html').build()

    # # Create dummy html file for immediate menu link creation
    # with open(outfile, 'w') as f:
    #     f.write('Page is currently being updated and should be ready in some minutes.')

    # todo index.html for sites


def main():
    """CLI entry point, exits with EXIT_OK, EXIT_PARTIAL or EXIT_CANNOT_RUN"""
    logger.prepare_console_streams()
    # CLI settings
    args = cli.get_args()
    args = cli.validate_args(args)
    try:
        dataflow = DataFlow(site=args.site,
                            datatype=args.datatype,
                            access=args.access,
                            filegroup=args.filegroup,
                            dirconf=args.dirconf,
                            year=args.year,
                            month=args.month,
                            filelimit=args.filelimit,
                            newestfiles=args.newestfiles,
                            testupload=args.test_upload,
                            ingest=not args.dry_run,
                            batch_size=args.batch_size)
    except RunError as e:
        # Raised before the run log exists, so only on the console (stderr)
        print(f"{dt.datetime.now():%Y-%m-%d %H:%M:%S} ERROR: dataflow {args.site} {args.datatype} "
              f"{args.filegroup} cannot run: {e}", file=sys.stderr)
        sys.exit(EXIT_CANNOT_RUN)
    sys.exit(dataflow.exit_code)


if __name__ == '__main__':
    main()
