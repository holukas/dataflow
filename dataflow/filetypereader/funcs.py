import datetime as dt
import fnmatch
import os
import re
from pathlib import Path

import numpy as np
import pandas as pd
import yaml


# Original date/time columns that are used to build the timestamp index (data_build_timestamp)
ORIG_TIMESTAMP_COLS = ('DOY', 'YEAR', 'MONTH', 'DAY', 'HOUR', 'MINUTE', 'TIME')


def remove_orig_timestamp_cols(df) -> pd.DataFrame:
    """Remove original datetime columns that were used to build the timestamp index."""
    for col in ORIG_TIMESTAMP_COLS:
        try:
            df = df.drop(col, axis=1, inplace=False)
        except KeyError as e:
            pass
    return df


class ConfigError(ValueError):
    """Filetype configs that cannot be used (missing, unknown or wrong settings)"""


# Settings of a filetype (issue #24). Checked when the configs are loaded, so a missing or
# misspelled key stops the run with a clear message before any file is read, instead of a
# KeyError in the middle of a run.
# Required: no default would be safe (reading, timestamps, missing values, tags).
FILETYPE_REQUIRED = ('filetype_id', 'filetype_dateparser', 'filetype_valid_from', 'filetype_valid_to',
                     'filegroup', 'data_version', 'data_headerrows', 'data_timestamp_column',
                     'data_timestamp_format', 'data_na_values', 'data_delimiter', 'data_raw_freq',
                     'data_timestamp_timezone_offset_to_utc_hours')
# Optional with a default: the value that switches the setting off. Used only when the key
# is missing (all filetype configs of Dec 2026 set all of them).
# 'can_be_used_by_filescanner' was removed (issue #48): it had no effect since 2023, a filetype is
# switched off by the suffix '-IGNORE' in its name. The check reports it as an unknown setting.
FILETYPE_DEFAULTS = {'filetype_priority': 0, 'filetype_gzip': False,
                     'data_skiprows': False, 'data_build_timestamp': False, 'data_encoding': 'utf-8',
                     'data_special_format': False, 'data_vars_parse_pos_indices': False,
                     'data_keep_good_rows': False, 'data_remove_bad_rows': False}
# Optional without a default. 'data_vars' is required unless 'data_vars_from' is given.
FILETYPE_OPTIONAL = ('data_vars', 'data_vars2', 'data_vars_from', 'data_vars_select',
                     'data_vars_field_suffix', 'data_vars_order')
VAR_REQUIRED = ('field', 'units', 'measurement')
VAR_OPTIONAL = ('gain', 'offset', 'rawfunc', 'ignore_after', 'ignore_between', 'parse_pos_indices')
SPECIAL_FORMATS = (False, '-ALTERNATING-', '-ICOSSEQ-')
_MAX_PROBLEMS_SHOWN = 30

# Date directives allowed in 'filetype_dateparser' (issue #30). All have a fixed width, so the
# length of the date part of the filename follows from the format alone (filedate_length).
# %b is the English month abbreviation (Jan ... Dec). Directives with a variable width (%B, %A,
# %f, %z, ...) cannot be used: the filescanner would not know where the date part ends.
FILEDATE_DIRECTIVES = frozenset('YymdHMSjb%')
_FILEDATE_DIRECTIVE = re.compile('%(.?)', flags=re.DOTALL)
# Any date gives the same width for the directives above. Day 363 of a leap year, so that
# %j has three digits.
_FILEDATE_REFERENCE = dt.datetime(2000, 12, 28, 23, 59, 59)


def filedate_length(dateparser: str) -> int:
    """Length of the filename part that 'filetype_dateparser' (a strptime format) parses

    E.g. 22 for 'DAV_Meteo_NABEL_%y%m%d' and 19 for 'meteo%Y%m%d%H.a%M'. The filescanner parses
    filename[:length], so the date part must be at the start of the filename, and the filename
    can go on after it (e.g. 'Davos10Min-%Y%m%d-' for 'Davos10Min-20231201-0001.dat').
    """
    return len(_FILEDATE_REFERENCE.strftime(dateparser))


def _check_dateparser(filetype: str, dateparser) -> list:
    """Problems with 'filetype_dateparser': false, 'get_from_filepath', a format or a list of these"""
    problems = []
    for parser in (dateparser if isinstance(dateparser, list) else [dateparser]):
        if parser is False or parser == 'get_from_filepath':
            continue
        if not isinstance(parser, str) or not parser:
            problems.append(f"{filetype}: filetype_dateparser must be a date format like "
                            f"'meteo%Y%m%d%H.a%M', false or get_from_filepath, not {parser!r}")
            continue
        directives = _FILEDATE_DIRECTIVE.findall(parser)
        bad = sorted({f"%{d}" if d else "'%' at the end" for d in directives if d not in FILEDATE_DIRECTIVES})
        if bad:
            problems.append(f"{filetype}: filetype_dateparser {parser!r}: {', '.join(bad)} cannot be "
                            f"used, only {', '.join(sorted(f'%{d}' for d in FILEDATE_DIRECTIVES))}")
        # strptime cannot parse a directive twice (re.error, not ValueError: the run would stop)
        twice = sorted({f"%{d}" for d in directives if d != '%' and directives.count(d) > 1})
        if twice:
            problems.append(f"{filetype}: filetype_dateparser {parser!r}: {', '.join(twice)} "
                            f"used more than once, strptime cannot parse this")
    return problems


def get_conf_filetypes(folder: Path, ext: str = 'yaml') -> dict:
    """Search config files with file extension *ext* in folder *dir*

    The returned dict is ordered: the filescanner assigns the *first* matching
    filetype to a file, so the order matters when more than one filetype matches
    the same file. Files are read in sorted order (the same on Windows and Linux),
    then filetypes are sorted by 'filetype_priority' (see _sort_by_priority).

    The configs are checked (see FILETYPE_REQUIRED and the checks below); missing
    optional keys get their default (FILETYPE_DEFAULTS). Raises ConfigError with all
    problems found in the folder.
    """
    folder = str(folder)  # Required as string for os.walk
    conf_filetypes = {}
    sources = {}  # Filetype -> config file, for the error messages
    problems = []
    for root, dirs, files in os.walk(folder):
        dirs.sort()  # In-place, makes os.walk visit subfolders in sorted order
        for f in sorted(files):
            if fnmatch.fnmatchcase(f, f'*.{ext}'):  # Case-sensitive, also on Windows (like on gl-calcs)
                _filepath = Path(root) / f
                _dict = read_configfile(config_file=_filepath)
                # One filetype per file. Before, only the first top-level key was used and
                # a second filetype with the same name replaced the first one silently.
                if not isinstance(_dict, dict) or len(_dict) != 1 \
                        or not isinstance(next(iter(_dict.values())), dict):
                    problems.append(f"{_filepath}: must contain exactly one filetype "
                                    f"(one top-level name with its settings)")
                    continue
                _key, _vals = next(iter(_dict.items()))
                _source = os.path.relpath(_filepath, folder)  # Short, the folder is in the message
                if _key in conf_filetypes:
                    problems.append(f"{_key}: defined twice, in {sources[_key]} and {_source}")
                    continue
                conf_filetypes[_key] = _vals
                sources[_key] = _source
    for filetype, filetypeconf in conf_filetypes.items():
        problems += _check_filetype(filetype=filetype, conf=filetypeconf, source=sources[filetype])
        # Variables before data_vars_from is resolved: the variables taken from another
        # filetype are checked there, so all problems can be reported at once
        problems += _check_data_vars(filetype=filetype, conf=filetypeconf)
    _raise_if_problems(problems=problems, folder=folder)

    conf_filetypes = {ft: {**FILETYPE_DEFAULTS, **conf} for ft, conf in conf_filetypes.items()}
    try:
        conf_filetypes = _resolve_data_vars(conf_filetypes=conf_filetypes)
    except ValueError as e:
        raise ConfigError(f"Problem in the filetype configs in {folder}:\n  {e}") from None

    conf_filetypes = _sort_by_priority(conf_filetypes=conf_filetypes)
    return conf_filetypes


def _raise_if_problems(problems: list, folder: str) -> None:
    if not problems:
        return
    shown = problems[:_MAX_PROBLEMS_SHOWN]
    more = f"\n  ... and {len(problems) - len(shown)} more" if len(problems) > len(shown) else ""
    raise ConfigError(f"{len(problems)} problem{'s' if len(problems) != 1 else ''} in the filetype "
                      f"configs in {folder}:\n  " + "\n  ".join(shown) + more)


def _check_filetype(filetype: str, conf: dict, source) -> list:
    """Problems with the settings of one filetype (before defaults are added)"""
    problems = []
    known = set(FILETYPE_REQUIRED) | set(FILETYPE_DEFAULTS) | set(FILETYPE_OPTIONAL)
    unknown = [k for k in conf if k not in known]
    if unknown:
        problems.append(f"{filetype}: unknown setting(s) {', '.join(map(str, unknown))} "
                        f"(misspelled?) in {source}")
    missing = [k for k in FILETYPE_REQUIRED if k not in conf]
    if 'data_vars' not in conf and not conf.get('data_vars_from'):
        missing.append('data_vars (or data_vars_from)')
    if missing:
        problems.append(f"{filetype}: missing setting(s) {', '.join(missing)} in {source}")

    # Values that would fail in the middle of a run
    valid = [conf.get(k) for k in ('filetype_valid_from', 'filetype_valid_to')]
    for key, value in zip(('filetype_valid_from', 'filetype_valid_to'), valid):
        if key in conf and not isinstance(value, dt.datetime):
            problems.append(f"{filetype}: {key} must be a date and time like 2024-01-01 00:00:00, "
                            f"not {value!r}")
    if all(isinstance(v, dt.datetime) for v in valid) and valid[0] > valid[1]:
        problems.append(f"{filetype}: filetype_valid_from is after filetype_valid_to")
    special_format = conf.get('data_special_format', False)
    if special_format not in SPECIAL_FORMATS:
        problems.append(f"{filetype}: data_special_format must be false, '-ALTERNATING-' or "
                        f"'-ICOSSEQ-', not {special_format!r}")
    freq = conf.get('data_raw_freq')
    if isinstance(freq, list):
        if special_format != '-ALTERNATING-' or len(freq) != 2:
            problems.append(f"{filetype}: data_raw_freq can only be a list of two time resolutions "
                            f"for data_special_format '-ALTERNATING-'")
    elif 'data_raw_freq' in conf and not isinstance(freq, str):
        problems.append(f"{filetype}: data_raw_freq must be a time resolution like 30min, not {freq!r}")
    offset = conf.get('data_timestamp_timezone_offset_to_utc_hours')
    if 'data_timestamp_timezone_offset_to_utc_hours' in conf \
            and (isinstance(offset, bool) or not isinstance(offset, (int, float))):
        problems.append(f"{filetype}: data_timestamp_timezone_offset_to_utc_hours must be a number "
                        f"of hours like 1, not {offset!r}")
    if special_format == '-ALTERNATING-' and not conf.get('data_keep_good_rows'):
        problems.append(f"{filetype}: data_special_format '-ALTERNATING-' needs data_keep_good_rows")
    if 'filetype_dateparser' in conf:
        problems += _check_dateparser(filetype=filetype, dateparser=conf['filetype_dateparser'])
    # Files without header rows get their column names from the order of data_vars. The
    # data_vars built from data_vars_from (base order, then data_vars_select, then the
    # explicit entries) do not keep the column order of the file (issue #30).
    if conf.get('data_vars_from') and 'data_headerrows' in conf and not conf['data_headerrows']:
        problems.append(f"{filetype}: data_vars_from cannot be used for files without header rows "
                        f"(data_headerrows: {conf['data_headerrows']!r}), the column names come "
                        f"from the order of data_vars")
    for key in ('data_vars', 'data_vars2'):
        if key in conf and not isinstance(conf[key], dict):
            problems.append(f"{filetype}: {key} must be a list of variables (name: settings)")
    return problems


def _check_data_vars(filetype: str, conf: dict) -> list:
    """Problems with the variables of one filetype

    Entries that are not a dict (e.g. a note for the timestamp column of the NABEL files)
    are left as they are: they are only names of columns that are not uploaded.
    """
    problems = []
    for key in ('data_vars', 'data_vars2'):
        for rawvar, settings in (conf.get(key) or {}).items():
            if not isinstance(settings, dict):
                continue
            missing = [k for k in VAR_REQUIRED if k not in settings]
            unknown = [k for k in settings if k not in VAR_REQUIRED and k not in VAR_OPTIONAL]
            if missing:
                problems.append(f"{filetype}: {key} {rawvar}: missing {', '.join(missing)}")
            if unknown:
                problems.append(f"{filetype}: {key} {rawvar}: unknown setting(s) "
                                f"{', '.join(map(str, unknown))} (misspelled?)")
    return problems


def _sort_by_priority(conf_filetypes: dict) -> dict:
    """Sort filetypes so that filetypes with a higher 'filetype_priority' come first

    'filetype_priority' is optional (default 0). It is needed when a specific filetype
    and a generic filetype match the same file, e.g. the EddyPro run 'MGA4-COS' of
    CH-LS2 (specific) and all EddyPro Level-0 files (generic): the filescanner uses
    the first match, so the specific filetype must be checked first. The sort is
    stable, filetypes with the same priority keep their order.
    """
    order = sorted(conf_filetypes.keys(),
                   key=lambda ft: conf_filetypes[ft].get('filetype_priority', 0),
                   reverse=True)
    return {ft: conf_filetypes[ft] for ft in order}


def _resolve_data_vars(conf_filetypes: dict) -> dict:
    """Build 'data_vars' for filetypes that reuse the variables of another filetype

    Optional settings in a filetype:
        data_vars_from: name of another filetype in the same folder, its 'data_vars'
            are used as the base
        data_vars_select: list of fnmatch patterns (case-sensitive), e.g.
            ['FC', 'FC_*', 'CO2*']. Only base variables that match at least one
            pattern are kept. Default: all base variables are kept.
        data_vars_field_suffix: e.g. '_MGA4'. Appended to the raw variable name for
            all variables without an explicit 'field' (field: false), e.g. raw
            variable 'FC' is uploaded as 'FC_MGA4'.
        data_vars: explicit entries, these add to or replace selected base entries.
            The suffix is also applied to explicit entries with 'field: false'.
    """
    for filetype, filetypeconf in conf_filetypes.items():
        base_filetype = filetypeconf.get('data_vars_from')
        if not base_filetype:
            continue
        if base_filetype not in conf_filetypes:
            raise ValueError(f"Filetype {filetype}: the filetype given in "
                             f"'data_vars_from: {base_filetype}' was not found.")
        if conf_filetypes[base_filetype].get('data_vars_from'):
            raise ValueError(f"Filetype {filetype}: 'data_vars_from: {base_filetype}' "
                             f"must point to a filetype that defines its own 'data_vars'.")

        base_data_vars = conf_filetypes[base_filetype]['data_vars']
        patterns = filetypeconf.get('data_vars_select') or ['*']
        data_vars = {rawvar: dict(settings)  # Copy, the base filetype must not change
                     for rawvar, settings in base_data_vars.items()
                     if any(fnmatch.fnmatchcase(rawvar, p) for p in patterns)}
        explicit_data_vars = filetypeconf.get('data_vars') or {}
        data_vars.update({rawvar: dict(settings) for rawvar, settings in explicit_data_vars.items()})

        suffix = filetypeconf.get('data_vars_field_suffix') or ''
        if suffix:
            for rawvar, settings in data_vars.items():
                if not settings.get('field'):
                    settings['field'] = f"{rawvar}{suffix}"

        filetypeconf['data_vars'] = data_vars
    return conf_filetypes


def read_configfile(config_file) -> dict:
    """
    Load configuration from YAML file

    kudos: https://stackoverflow.com/questions/57687058/yaml-safe-load-special-character-from-file

    :param config_file: YAML file with configuration
    :return: dict
    """
    with open(config_file, 'r', encoding='utf-8') as f:
        data = yaml.safe_load(f)
        # data = yaml.load(f, Loader=SafeLoader)
    return data


def remove_unnamed_cols(df) -> pd.DataFrame:
    """Remove columns that do not have a column name"""
    newcols = []
    for col in df.columns:
        if any('Unnamed' in value for value in col):
            pass
        else:
            newcols.append(col)
    df = df[newcols]
    df.columns = pd.MultiIndex.from_tuples(newcols)
    return df


def rename_unnamed_units(df) -> pd.DataFrame:
    """Units not given in files with two-row header yields "Unnamed ..." units"""
    newcols = []
    for col in df.columns:
        if any('Unnamed' in value for value in col):
            col = (col[0], '-not-given-')
        newcols.append(col)
    df.columns = pd.MultiIndex.from_tuples(newcols)
    return df


def combine_duplicate_cols(df: pd.DataFrame) -> pd.DataFrame:
    """Combine duplicate columns into a single Series and add it back to the dataframe."""
    dupl_cols = df.columns[df.columns.duplicated()].tolist()
    if dupl_cols:

        dupl_cols_subset_df = df[dupl_cols].copy()  # Make subset with duplicate cols only
        dupl_cols_subset_df = dupl_cols_subset_df.sort_index(axis=1,
                                                             inplace=False)  # lexsort for better performance
        df = df.drop(dupl_cols, axis=1, inplace=False)  # Remove duplicate cols from main data

        for dc_col in dupl_cols:
            dc_merged_s = pd.Series()

            for subcol_ix, subcol_name in enumerate(dupl_cols_subset_df[dc_col].columns):
                subcol_s = dupl_cols_subset_df[dc_col].iloc[:, subcol_ix].copy()
                subcol_s = subcol_s.dropna()
                if subcol_ix == 0:
                    dc_merged_s = subcol_s
                else:
                    dc_merged_s = pd.concat([dc_merged_s, subcol_s], axis=0)

            dc_merged_s = remove_index_duplicates(data=dc_merged_s)

            df[dc_merged_s.name] = dc_merged_s

    return df


def add_units_row(df) -> pd.DataFrame:
    """Units not given in files with single-row header"""
    if not isinstance(df.columns, pd.MultiIndex):
        newcols = []
        for col in df.columns:
            newcol = (col, '-not-given-')
            newcols.append(newcol)
        df.columns = pd.MultiIndex.from_tuples(newcols)
    return df


def remove_index_duplicates(data: pd.DataFrame or pd.Series, keep='last') -> pd.DataFrame or pd.Series:
    data = data[~data.index.duplicated(keep=keep)]
    return data


def sort_timestamp(df) -> pd.DataFrame:
    df = df.sort_index(inplace=False)
    return df


def sanitize_data(df) -> pd.DataFrame:
    # Sanitize data
    # Replace inf and -inf with NAN
    # Sometimes inf or -inf can appear, they are interpreted
    # as some sort of number (i.e., the column dtype does not
    # become 'object' and they are not a string) but cannot be
    # handled.
    df = df.replace([np.inf, -np.inf], np.nan, inplace=False)
    return df


def remove_bad_data_rows(df, badrows_ids, badrows_col) -> pd.DataFrame:
    """Remove bad data rows, needed for irregular formats"""
    for ix, badrows_id in enumerate(badrows_ids):
        filter_badrows = df.iloc[:, badrows_col] != badrows_id
        df = df[filter_badrows].copy()
    return df
