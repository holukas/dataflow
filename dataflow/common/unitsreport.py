"""Reports of variables whose units are not in units.yaml

Units that are not a key in units.yaml are stored as '-not-defined-' in the database.
When the unit is added to units.yaml later, a new upload creates a second series next
to the '-not-defined-' one (issue #14). These reports show what is missing, so units.yaml
or the filetype configs can be fixed before the data is uploaded.

Used by DataFlow (report 3-2 of each run, the per-variable columns of 3-1) and by
dataflow.local_run.units_report (combined report of many runs, and a check of the
configs without scanning files).
"""
import pandas as pd

# Where the unit that is missing in units.yaml comes from
SOURCE_CONFIG = 'config'  # 'units:' of the variable in the filetype YAML
SOURCE_FILE = 'file header'  # units row of the data file ('units: false' in the config)

# Columns of the per-variable table (one row per variable and unit)
VAR_KEYS = ['site', 'datatype', 'filegroup', 'filetype', 'raw_varname', 'field', 'measurement',
            'unit', 'source']
VAR_COLS = VAR_KEYS + ['n_files', 'first_date', 'last_date', 'example_file']

# Columns of the per-unit table (one row per unit and source)
UNIT_COLS = ['unit', 'source', 'n_vars', 'variables', 'sites', 'filegroups', 'filetypes',
             'measurements', 'first_date', 'last_date', 'example_file', 'fix']


def missing_unit_of_var(data_vars: dict, raw_varname: str, raw_units: str) -> tuple[str, str]:
    """Unit that was looked up in units.yaml for a variable, and where it came from

    Same rule as DataFlow._get_units_naming_convention: the 'units' of the variable in
    the filetype config wins, otherwise the unit from the file header is used.
    """
    conf_units = (data_vars.get(raw_varname) or {}).get('units')
    if conf_units:
        return str(conf_units), SOURCE_CONFIG
    return str(raw_units), SOURCE_FILE


def per_var_table(records: list[dict]) -> pd.DataFrame:
    """One row per variable and unit, from one record per variable and file

    A record has the keys in VAR_KEYS plus 'filename', 'first_date' and 'last_date'.
    """
    if not records:
        return pd.DataFrame(columns=VAR_COLS)
    df = pd.DataFrame(records)
    for c in ('first_date', 'last_date'):
        df[c] = pd.to_datetime(df[c], utc=True, errors='coerce')
    out = df.groupby(VAR_KEYS, dropna=False, sort=False).agg(
        n_files=('filename', 'nunique'),
        first_date=('first_date', 'min'),
        last_date=('last_date', 'max'),
        example_file=('filename', 'first')).reset_index()
    return out.sort_values(['unit', 'site', 'filetype', 'raw_varname']).reset_index(drop=True)[VAR_COLS]


def per_unit_table(per_var: pd.DataFrame) -> pd.DataFrame:
    """One row per missing unit, with all variables that use it"""
    if per_var.empty:
        return pd.DataFrame(columns=UNIT_COLS)
    df = per_var.copy()
    for c in ('first_date', 'last_date'):
        df[c] = pd.to_datetime(df[c], utc=True, errors='coerce')

    def _join(s):
        return '; '.join(sorted(set(str(v) for v in s.dropna())))

    out = df.groupby(['unit', 'source'], dropna=False, sort=False).agg(
        n_vars=('raw_varname', 'size'),
        variables=('raw_varname', _join),
        sites=('site', _join),
        filegroups=('filegroup', _join),
        filetypes=('filetype', _join),
        measurements=('measurement', _join),
        first_date=('first_date', 'min'),
        last_date=('last_date', 'max'),
        example_file=('example_file', 'first')).reset_index()
    out['fix'] = out['source'].map({
        SOURCE_CONFIG: "add the unit to units.yaml, or correct 'units:' in the filetype config",
        SOURCE_FILE: "add the unit to units.yaml (it comes from the data file)"}).fillna('')
    return out.sort_values(['n_vars', 'unit'], ascending=[False, True]).reset_index(drop=True)[UNIT_COLS]


def summary_lines(per_unit: pd.DataFrame, max_units: int = 8, ingest: bool = True) -> list[str]:
    """Short text for the console: number of units and variables, the biggest units first
    (ingest=False: dry run, nothing was uploaded)"""
    if per_unit.empty:
        return []
    n_units, n_vars = len(per_unit), int(per_unit['n_vars'].sum())
    _u = "1 unit is" if n_units == 1 else f"{n_units} units are"
    _v = "1 variable" if n_vars == 1 else f"{n_vars} variables"
    shown = [f"{r.unit} ({'file' if r.source == SOURCE_FILE else r.source}, {r.n_vars} vars)"
             for r in per_unit.head(max_units).itertuples()]
    more = f", ... ({n_units - max_units} more)" if n_units > max_units else ""
    _upload = "uploaded" if ingest else "would be uploaded"
    return [f"{_u} not in units.yaml ({_v}, {_upload} with units '-not-defined-'):",
            f"  {', '.join(shown)}{more}"]
