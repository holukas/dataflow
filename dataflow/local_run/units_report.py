"""Overview of units that are not in units.yaml, across many runs and all configs

Two parts, both written as CSV files to one output folder:

1. Scanned files: collects the variables with units_missing of the reports 3-1 of all runs below
   the runs folder (e.g. scan runs with ingest=False for many sites and filegroups) into
   one table per unit and one per variable. Units from file headers are only found here.
2. Configs: checks the 'units:' of every variable in all filetype configs against
   units.yaml, without reading any data file (takes seconds).

Usage (from the repo root):
    uv run python -m dataflow.local_run.units_report --dirconf F:\\dev\\poet\\configs
    uv run python -m dataflow.local_run.units_report --dirconf ... --runs <runs folder> --out <folder>

Default runs folder: 'out_dataflow' from dirs.yaml + 'runs'. Default output folder:
<runs folder>/units_report_<date-time>.
"""
import argparse
import datetime as dt
from pathlib import Path

import pandas as pd

from ..common import unitsreport
from ..filetypereader.funcs import get_conf_filetypes, read_configfile, ConfigError


def _read_coverage(path: Path) -> pd.DataFrame:
    """Variables of one report 3-1 whose units are not in units.yaml, as per-variable rows

    Site, datatype and filegroup are from the run folder: <runs>/<site>/<datatype>/<filegroup>/<run id>.
    """
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    df = df.loc[df['units_missing'] != ''].copy()
    if df.empty:
        return pd.DataFrame(columns=unitsreport.VAR_COLS)
    site, datatype, filegroup = path.parent.parts[-4:-1]
    df['unit'] = df['units_missing'].str.split('; ')
    df = df.explode('unit')
    df = df.rename(columns={'config_filetype': 'filetype', 'units_source': 'source',
                            'n_files_with_data': 'n_files', 'last_file': 'example_file'})
    df['site'], df['datatype'], df['filegroup'] = site, datatype, filegroup
    return df[unitsreport.VAR_COLS]


def collect_scanned(runs_dir: Path) -> tuple[pd.DataFrame, int]:
    """Per-variable rows with units not in units.yaml from all reports 3-1 below runs_dir,
    and the number of reports

    The same variable can be in several runs (e.g. scans of different years): it is
    listed once, with the earliest first date, the latest last date and the sum of files.
    """
    files = sorted(runs_dir.rglob('3-1_*_varscanner_vars_coverage.csv'))
    if not files:
        return pd.DataFrame(columns=unitsreport.VAR_COLS), 0
    df = pd.concat([_read_coverage(f) for f in files], ignore_index=True)
    if df.empty:
        return pd.DataFrame(columns=unitsreport.VAR_COLS), len(files)
    df['n_files'] = pd.to_numeric(df['n_files'], errors='coerce')
    for c in ('first_date', 'last_date'):
        df[c] = pd.to_datetime(df[c], utc=True, errors='coerce')
    df = df.groupby(unitsreport.VAR_KEYS, dropna=False, sort=False).agg(
        n_files=('n_files', 'sum'),
        first_date=('first_date', 'min'),
        last_date=('last_date', 'max'),
        example_file=('example_file', 'first')).reset_index()
    return df[unitsreport.VAR_COLS], len(files)


def check_configs(dirconf: Path) -> pd.DataFrame:
    """Per-variable rows for all configured units that are not keys in units.yaml"""
    conf_unitmapper = read_configfile(config_file=dirconf / 'units.yaml')
    root = dirconf / 'filegroups'
    # Filetype folders as dataflow reads them: raw/<site>/<filegroup>, processed/<filegroup>
    folders = [(p.parent.name, 'raw', p) for p in sorted(root.glob('raw/*/*')) if p.is_dir()]
    folders += [('all sites', 'processed', p) for p in sorted(root.glob('processed/*')) if p.is_dir()]
    rows = []
    for site, datatype, folder in folders:
        try:
            conf_filetypes = get_conf_filetypes(folder=folder)
        except ConfigError as e:
            # dataflow would not run with these configs either; report and check the rest
            print(f"WARNING: skipped, {e}")
            continue
        for filetype, conf in conf_filetypes.items():
            valid = f"{conf.get('filetype_valid_from')} .. {conf.get('filetype_valid_to')}"
            for key in ('data_vars', 'data_vars2'):
                for raw_varname, settings in (conf.get(key) or {}).items():
                    settings = settings if isinstance(settings, dict) else {}
                    unit = settings.get('units')
                    if unit and unit not in conf_unitmapper:
                        rows.append(dict(site=site, datatype=datatype, filegroup=folder.name,
                                         filetype=filetype, raw_varname=raw_varname,
                                         field=settings.get('field') or raw_varname,
                                         measurement=settings.get('measurement'), unit=str(unit),
                                         source=unitsreport.SOURCE_CONFIG, n_files=None,
                                         first_date=None, last_date=None, example_file=valid))
    df = pd.DataFrame(rows, columns=unitsreport.VAR_COLS)
    return df.rename(columns={'example_file': 'filetype_valid'})


def _print_top(title: str, per_unit: pd.DataFrame, n: int = 25) -> None:
    print(f"\n{title}")
    if per_unit.empty:
        print("  none")
        return
    w = max(len(str(u)) for u in per_unit['unit'].head(n))
    for r in per_unit.head(n).itertuples():
        print(f"  {str(r.unit):<{w}}  {r.source:<11}  {r.n_vars:>5} vars  {r.sites}")
    if len(per_unit) > n:
        print(f"  ... {len(per_unit) - n} more units, see the CSV files")


def main():
    parser = argparse.ArgumentParser(description="Units that are not in units.yaml, "
                                                 "from scan runs and from the configs")
    parser.add_argument('--dirconf', required=True, help="Folder with the configs (units.yaml, filegroups)")
    parser.add_argument('--runs', default=None, help="Folder with run outputs, searched recursively for "
                                                     "3-1_*_varscanner_vars_coverage.csv (default: out_dataflow "
                                                     "from dirs.yaml + 'runs')")
    parser.add_argument('--out', default=None, help="Output folder (default: <runs>/units_report_<date-time>)")
    args = parser.parse_args()

    dirconf = Path(args.dirconf)
    runs_dir = Path(args.runs) if args.runs \
        else Path(read_configfile(config_file=dirconf / 'dirs.yaml')['out_dataflow']) / 'runs'
    out = Path(args.out) if args.out else runs_dir / f"units_report_{dt.datetime.now():%Y%m%d-%H%M%S}"
    out.mkdir(parents=True, exist_ok=True)

    # 1. Scanned files
    scanned_vars, n_reports = collect_scanned(runs_dir) if runs_dir.is_dir() else (pd.DataFrame(), 0)
    scanned_units = unitsreport.per_unit_table(scanned_vars) if not scanned_vars.empty \
        else pd.DataFrame(columns=unitsreport.UNIT_COLS)
    scanned_units.to_csv(out / 'units_missing_scanned_per_unit.csv', index=False)
    scanned_vars.to_csv(out / 'units_missing_scanned_per_var.csv', index=False)

    # 2. Configs
    config_vars = check_configs(dirconf)
    config_units = unitsreport.per_unit_table(config_vars.rename(columns={'filetype_valid': 'example_file'})) \
        if not config_vars.empty else pd.DataFrame(columns=unitsreport.UNIT_COLS)
    config_units = config_units.drop(columns=['first_date', 'last_date', 'example_file'], errors='ignore')
    config_units.to_csv(out / 'units_missing_configs_per_unit.csv', index=False)
    config_vars.drop(columns=['n_files', 'first_date', 'last_date']).to_csv(
        out / 'units_missing_configs_per_var.csv', index=False)

    print(f"Units not in {dirconf / 'units.yaml'}")
    _print_top(f"From scan runs ({n_reports} reports 3-1 found below {runs_dir}): "
               f"{len(scanned_units)} units, {len(scanned_vars)} variables", scanned_units)
    _print_top(f"From the filetype configs: {len(config_units)} units, {len(config_vars)} variables",
               config_units)
    print(f"\nCSV files: {out}")


if __name__ == '__main__':
    main()
