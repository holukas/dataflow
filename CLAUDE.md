# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

`dataflow` is a CLI tool that scans folders for data files, assigns a **filetype** to each found
file (by matching filename patterns and parsing dates), reads the matched files, and uploads their
time series data to an **InfluxDB** v2 database. It runs on the `gl-calcs` Linux server (RHEL 8.9)
that hosts the database, typically automated via cronjobs, but can also be run manually from a
local Windows machine.

The project is part of `POET`. It is installed in production via `pipx` from a `uv build` tarball.

## Commands

Dependency management is via **uv** (Python **3.12**, pinned via `requires-python` in
`pyproject.toml`; `.python-version` is gitignored and not part of the repo). Deps are locked in
`uv.lock`; uv auto-downloads Python 3.12 if missing.

```bash
uv sync                   # create .venv and install all (locked) deps
uv run dataflow -h        # run the console script inside the managed env
uv run python ./dataflow/main.py ...   # or run from source directly
uv build                  # build sdist + wheel into ./dist for pipx deploy
uv export --frozen --no-hashes --no-emit-project --no-dev --format requirements-txt -o dist/constraints.txt
                          # pinned versions from uv.lock; the server installs with
                          # pipx --pip-args="-c constraints.txt" (see README), else it gets newer libs
uv lock                   # re-resolve uv.lock after editing pyproject dependencies
```

Run the CLI (positional args, then options):

```bash
# via the installed console script (pipx) — entry point is dataflow:main.main
dataflow <site> <datatype> <access> <filegroup> <dirconf> [-y YEAR] [-m MONTH] [-l FILELIMIT] [-n NEWESTFILES] [--dry-run] [--test-upload] [--batch-size N]
# --dry-run = ingest=False: full scan/read/reports, no database client, dbconf.yaml not read
# --test-upload = testupload=True: upload to bucket 'a'
# --batch-size = batch_size: points per write request (default BATCH_SIZE_DEFAULT, 50000)

# or directly from source
python ./dataflow/main.py ch-aws raw mount 10_meteo /home/holukas/source_code/configs -y 2023 -n 10
python ./dataflow/main.py -h
```

Positional args:
- `site` — site abbreviation, e.g. `ch-dav`, `ch-aws`
- `datatype` — `raw` or `processed`
- `access` — `server` (network address, off-server), `mount` (mounted path on `gl-calcs`), or `local`
- `filegroup` — data subfolder/group, e.g. `10_meteo`, `20_ec_fluxes`
- `dirconf` — path to the external configs folder (see below)

There is **no test suite** in this repo.

### Local/manual runs

For manual uploads from a dev machine, edit and run `dataflow/local_run/local_run.py`. Site/filegroup
blocks are toggled by commenting/uncommenting; it launches one `multiprocessing.Process` per filegroup
via `dataflow/local_run/calls.py` → `run_dataflow()`. Its flags: `testupload` (upload to the `a`
bucket instead of the real one, CLI `--test-upload`), `ingest` (set `False` to run the full
scan/parse pipeline but skip the DB — no client is created and `dbconf.yaml` is not read; CLI
`--dry-run`), and `nrows` (limit rows per file, not on the CLI).

To check the server for files without filetype and variables not in the configs,
`dataflow.local_run.scan_files_vars` runs one dry run (`ingest=False`) per site/filegroup (one site
or `all` for raw, given or all filegroups; one job per filegroup and year, `-y 2020-` = year
folders on the server from 2020 on, `-p` jobs in parallel; reads the first 50 rows of each file, `--nrows`;
`--files-only` reads no file; jobs come from the configs, so server folders of sites or
filegroups without a configs folder are not scanned). Output: one folder per call,
`<out_dataflow>/runs/<site>/<datatype>/DF-<date-time>_<years>_<mode>/` (mode `files-only` or
`dry-run`, the same layout is meant for full uploads later), with the combined reports of all jobs
(`dataflow.local_run.scan_combine`: `1-1`/`1-2`/`3-1`/`3-2` added up over years, the others
stacked, `0-2` jobs table with links, `0-0` console lines of all jobs) and one page
`0-1_<id>_report.html`; inside it one folder per job, `<filegroup>_<year>/` (the `DataFlow`
argument `dir_out`), with the log, the reports and the page of that job
(`dataflow.local_run.report_html`, also callable on existing run folders: all reports and the log,
navigation, filter/sort, copy buttons). Report `3-0` is only in the job folders. `--upload`/`--test-upload` run the same jobs as uploads (all rows,
`detect_freq=True`, confirmation unless `--yes`), after `batch_db.prepare_upload` checked the
database; `--replace` deletes per filegroup before (predicate `site="<SITE>" AND filegroup="<fg>"`, the whole
range of the call: all data without `-y`/with `-y all`, from a year on with `-y 2020-`, else the years
or month in UTC, `batch_db.delete_ranges`, report `0-3`), refused when a filetype writes another `filegroup` tag. All local test output goes to
`F:\Sync\luhk_work\dev-data\poet-data\dataflow-data\tests` (`out_dataflow` in `dirs.yaml`).
`dir_out` (the run folder itself), `scan_only` (scan and write reports `1-*`, read no file) and
`detect_freq=False` (skip the time resolution detection, dry runs only) are `DataFlow` arguments
that are not on the CLI; the scan uses all three.

## Configuration lives OUTSIDE this repo

Configs are **not** in this repository. They live in a separate `configs` repo
(https://github.com/holukas/configs); locally it is checked out at **`F:\dev\poet\configs`**. Its
path is passed as the `dirconf` CLI arg. `dataflow` reads, from `dirconf`:
- `filegroups/<datatype>/<site>/<filegroup>/*.yaml` for `raw` (per-site filetype defs), or
  `filegroups/<datatype>/<filegroup>/*.yaml` for `processed` (shared across sites). Each `.yaml` is
  one filetype; all `.yaml`s under the resolved folder are loaded by `get_conf_filetypes`.
- `units.yaml` — unit naming-convention mapping: maps a raw unit (key) to a canonical unit (value),
  or `false` to keep the key unchanged. The unit looked up is the variable's `units:` from the
  filetype config, or, if that is `false`, the unit from the file header (`-not-given-` for files
  without a units row). **Units not present as a key get `units=-not-defined-` and are still
  uploaded**, on purpose (decided in issue #14: the data must be in the database, also before
  `units.yaml` is complete). Adding the unit later gives a second series on the next upload, so
  the old `-not-defined-` one has to be deleted (e.g. `--replace`). Report `3-2_*` (per unit) and the `units_missing` column of `3-1_*` (per variable) of each run, and `dataflow.local_run.units_report`
  (`common/unitsreport.py`) list them.
- `dirs.yaml` — base source dirs keyed by `<datatype>_<access>` (e.g. `raw_server`, `raw_mount`,
  `processed_local`), output dirs (`out_dataflow`, `out_dataflow_mount`), and per-site subfolder
  names (e.g. `ch-dav: CH-DAV_Davos`). The full source path is `<datatype>_<access>` base +
  site subfolder + filegroup (+ optional `/YEAR/MM`). Run output goes to `<out dir>/runs`
  (`_set_outdir`: `out_dataflow_mount` for `mount`, else `out_dataflow`); `units_report` reads
  `out_dataflow` + `runs` by default. The `runs` is always appended, so an out dir that already
  ends in `runs` gives `runs/runs`.

Database credentials are read from `<dirconf>_secret/dbconf.yaml` — i.e. a **sibling folder** with
`_secret` appended to the dirconf path (so locally `F:\dev\poet\configs_secret\dbconf.yaml`), kept
out of the configs repo for security. Supplies `url`, `token`, `org`.

A **filetype** YAML (top-level key = the filetype name, which by convention also encodes the file
naming pattern, e.g. `DAV10-RAW-PA-202112020000-TOA5-DAT-10S`) defines how to recognize and parse one
kind of file:
- recognition: `filetype_id` (fnmatch pattern(s)), `filetype_dateparser` (strptime pattern(s), or
  `get_from_filepath`, or `false` to use file mtime), `filetype_valid_from`/`filetype_valid_to`
  (date range the filetype applies to). A filetype whose name ends in `-IGNORE` is found but not
  read or uploaded (the only switch; `can_be_used_by_filescanner` was removed in #48, the config
  check reports it as unknown). Which filegroups are uploaded automatically is decided by the cron
  jobs on gl-calcs, not by the configs. A strptime pattern is parsed
  from the **start** of the filename, only the first `filedate_length(pattern)` characters (the
  length of a date written with the pattern, `funcs.py`), so the filename can go on after the date
  part (e.g. `Davos10Min-%Y%m%d-`). Hence only fixed-width directives are allowed, each at most once:
  `FILEDATE_DIRECTIVES` (`%Y %y %m %d %H %M %S %j %b %%`); the config check rejects others.
- reading: `data_delimiter`, `data_skiprows`, `data_headerrows`, `data_timestamp_column`,
  `data_timestamp_format`, `data_build_timestamp`, `data_na_values`, `filetype_gzip`, `data_encoding`,
  `data_special_format`, `data_raw_freq`, `data_keep_good_rows`/`data_remove_bad_rows`.
- variables: `data_vars` is a map of raw column name →
  `{ field: <naming-convention name>, units: <raw units or false>, measurement: <_measurement> }`,
  optionally with `gain`, `offset`, `rawfunc`, `ignore_after`, `ignore_between`, `parse_pos_indices`.
  `data_vars_parse_pos_indices: true` parses hpos/vpos/repl from the trailing `_H_V_R` of `field`.
- matching order and reuse (since v0.23.0, resolved at load time in `get_conf_filetypes`, so the
  rest of the pipeline only sees a normal `data_vars`): the filescanner assigns the **first**
  matching filetype, so `filetype_priority` (default 0, higher = checked first) lets a specific
  filetype win over a generic one that matches the same files. `data_vars_from: <filetype>` copies
  another filetype's `data_vars`, `data_vars_select` (fnmatch patterns) keeps only matching vars,
  `data_vars_field_suffix` appends a suffix to every `field: false` var. Used for CH-LS2, which has
  three EddyPro L0 runs (`IRGA75` → generic filetype; `MGA4-COS` → `_MGA4` suffix; `MGA4-N2O`).
  `data_vars_from` is not allowed for files without header rows (`data_headerrows: false`): their
  column names come from the order of `data_vars`, which the reuse does not keep.

See `_detect_filetype` in `filescanner.py` and the `FileTypeReader` constructor for the full set of
keys consumed. The allowed keys are listed in `filetypereader/funcs.py` (`FILETYPE_REQUIRED`,
`FILETYPE_DEFAULTS`, `FILETYPE_OPTIONAL`, `VAR_REQUIRED`, `VAR_OPTIONAL`): `get_conf_filetypes`
checks every filetype of the folder when loading (missing, unknown/misspelled keys, wrong
values, the same filetype name twice) and raises `ConfigError` with all problems, which stops the
run with exit code 1 before any file is read. **A new config key must be added to these lists.**
Missing optional keys get the value from `FILETYPE_DEFAULTS`.

## Architecture / data flow

The pipeline is orchestrated by the `DataFlow` class in `dataflow/main.py` (its `__init__` runs the
whole job). Stages:

1. **Config read** (`_read_configs`) — loads the four config dicts described above.

2. **FileScanner** (`dataflow/filescanner/filescanner.py`) — walks the source dir (`_walk`, with
   `os.scandir`: one `DirEntry.stat()` per file, free on Windows), skips
   ignored extensions/strings, and for each file calls `_detect_filetype`, which assigns a
   `config_filetype` by matching filename pattern AND parseable filedate AND the filetype's valid
   date range. Files with no match get `-not-defined-`. Applies `filelimit` (stops the walk) and
   `newestfiles` (newest determined by file **mtime** since v0.9.0). Writes several CSV reports to the run output
   dir (`1-0_*` all files with their filetype, `-not-defined-` or `...-IGNORE`, and
   `no_filetype_reason` from `_detect_filetype`; `1-1_*` every filetype of the config with its
   number of files and status (`filetypes_table`); `1-2_*` files without filetype, one row per name
   pattern (`no_filetype_table`, digits as `#`); `1-3_*` files skipped by extension or name
   (`FileScanner.skipped`); `1-4_*` folders/files that could not be read, only if there are any).   The destination DB bucket is `<site>_<datatype>` (or `a` for test uploads).
   Rules that keep Windows (dev) and gl-calcs (prod) runs the same:
   - Filename patterns (`filetype_id`, `ignored_strings`, `*.yaml` configs) use
     `fnmatch.fnmatchcase`, i.e. **case-sensitive on both systems** (`fnmatch.fnmatch` ignores case
     on Windows only). `ignored_extensions` are compared lowercase.
   - Folders and files are walked in **sorted order** (by name in `_walk`; links to folders are not
     followed, like `os.walk`), and `newestfiles` breaks mtime ties (same second) by filename and
     path (stable sort), because the listing order depends on the file system.
   - File mtimes (`filemtime`, and the filedate for `filetype_dateparser: false`) are in fixed
     UTC+1 (`MTIME_TZ`, CET without summer time, the same convention as all data timestamps), not
     the system time zone, so no time zone database is needed; `newestfiles` sorts by epoch seconds.
   - `.gz` files are skipped unless their name matches a `filetype_id` (gzip filetypes,
     `filetype_gzip: true`).
   - Files with the same name in different folders are all processed (deduped by full path in
     `DataFlow._filescanner`, with a warning).
   - Folders that cannot be listed and files that cannot be `stat`ed are logged as
     warnings, collected in `FileScanner.unreadable` and end the run with exit code 2.

3. **VarScanner** (`DataFlow._varscanner`) — for each matched file: read it via `FileTypeReader`,
   format/clean it, then loop over its columns building the line protocol of each variable
   (`_line_protocol`) and writing it to InfluxDB via the batching `write_api`. Produces CSV reports `2-0_*` (per-file data
   details) and `3-*` (`3-0` per variable and file, `3-2` units not in `units.yaml`, one row per
   unit, `3-1` config vs files per filetype (also vars not "greenlit" and, per variable, units not
   in `units.yaml`) via `coverage_table` from `_column_rows`, every column of every file read,
   also empty ones, not for `-ICOSSEQ-`).

4. **FileTypeReader** (`dataflow/filetypereader/filetypereader.py`) — wraps `pd.read_csv`. Tries the
   **c engine** first (about 4× faster, `low_memory=False` so dtypes are inferred from the whole
   column like the python engine) and keeps its result only if it is clean
   (`_c_result_doubtful`: no pandas warnings, no quote/delimiter/newline inside a text value).
   Otherwise, and for regex delimiters other than `\s+`, it reads with the **python engine** and its
   documented fallbacks (`EmptyDataError` → empty frame; a `ValueError` retry with
   `data_skiprows` + rows 0 and 1, only for files without header rows). On broken files (lines
   glued together, broken quotes) the two engines give different rows and the c engine can even
   return whole columns as NaN, so keep that check when changing the reader, and compare old vs new
   output on real files. `UnicodeDecodeError` is not retried (clear `ValueError` naming
   `data_encoding`). pandas warnings are recorded (not printed to stderr); skipped lines and rows
   with a missing or invalid timestamp are counted in `read_stats` (`get_read_stats()`) and logged
   (DEBUG; console WARNING from 5% or 100 rows). Builds the timestamp index from a single column or
   by combining columns (`_build_timestamp`, e.g. `YEAR0+MONTH1+DAY2+HOUR3+MINUTE4` or
   `YEAR+DOY+TIME`; invalid dates become NaT and are dropped, HOUR=24 is the next day 00:00, TIME=2400
   is invalid).

5. **Cleaning** (`DataFlow._format_data` + helpers in `dataflow/filetypereader/funcs.py`) — sort
   index, drop duplicate timestamps, coerce to numeric, drop bad rows, replace inf with NaN, add a
   units row to make columns a `(varname, units)` MultiIndex, combine duplicate columns. Returns
   `cleanstats` (rows with duplicate timestamps, rows removed by `data_remove_bad_rows`, values that
   were not numbers, per column), logged by `_log_cleanstats` (console WARNING from 5% or 100, only
   for duplicates and for columns in `data_vars`). The read and cleaning counts are columns
   `read_*`/`clean_*` of report `2-0_*`.

### Key concepts when modifying behavior

- **"greenlit" variables**: `data_vars` is a **whitelist** (allowed variables for the filetype's
  valid period), not the set of columns every file has; files of one filetype gain and lose
  columns over time. Only variables defined in the filetype's `data_vars` are uploaded;
  `create_varentry` marks others `-not-greenlit-` and they are reported but skipped. Variable names
  and units are mapped to a standardized naming convention (`field` and `units` via `units.yaml`).

- **DB tags**: the module-level `tags` list in `main.py` is the authoritative set of InfluxDB tag
  columns (site, varname, units, hpos/vpos/repl positions, freq, gain, offset, etc.). `field` is the
  InfluxDB `_field`, `measurement` is `_measurement`. A series is identified by measurement + all
  tags + field, so **any tag value that changes between two uploads of the same data creates a second
  series** with the same timestamps instead of overwriting. Keep tag values stable: `freq` uses the
  detected time resolution but falls back to `data_raw_freq` when detection fails (`_detect_frequency`,
  `freq_tag`); provenance tags (`config_filetype`, `data_version`, `gain`, `offset`, `raw_units`,
  `filegroup`) intentionally create new series when they change. Never add or remove tags casually.

- **Special formats** (`filetypeconf['data_special_format']`), handled in `_format_special_formats`:
  - `-ICOSSEQ-` (`special_format_icosseq.py`) — pivots rows-at-different-heights into one column per
    height; var names are generated dynamically so they can't be matched by exact name in config.
  - `-ALTERNATING-` (`special_format_alternating.py`) — one file holds rows of different record types
    identified by leading integer IDs; returns **two** DataFrames (hence much of the code treats
    `file_df` as a list and supports `data_vars2` / a list-valued `data_raw_freq`).

- **rawfuncs** (`dataflow/rawfuncs/`): per-variable transforms invoked when a `data_vars` entry has a
  `rawfunc` key, executed in `DataFlow._execute_rawfuncs`. Some are generic (`common.py`:
  `apply_gain_between_dates`, `add_offset_between_dates`, `calc_lwin`) and some are **site-specific**
  (`ch_cha.py`, `ch_fru.py`: e.g. `correct_o2`, `calc_swc_from_sdp`) — dispatched by `self.site`. A
  rawfunc either replaces an existing variable's data/metadata or creates a new derived variable.
  Gain/offset of the raw inputs are applied **before** a calculation (`_scale_rawfunc_input`, only
  if not 1/0, so values stay bit-identical), and calculated variables get gain 1 / offset 0
  (`_derived_meta`). A site without the function, an unknown rawfunc, or an SWC field without
  `SDP` raise a `ValueError` (the file fails); an SWC field without a depth is skipped with a
  warning.

- **frequency detection**: `common/times.py:DetectFrequency` infers the time resolution and compares
  it against the config's `data_raw_freq`.

- **Logging** (`dataflow/common/logger.py`): one logger per run (name = run id) with two handlers,
  closed by `logger.close_logger` at the end of `run()` (log nothing after that).
  The console (INFO, `HH:MM:SS message`, `WARNING:` prefix) shows only the run header, file counts
  per filetype, two lines per file (`[n/N]`), warnings and the run summary; keep it short and plain
  ASCII (it is appended to cron log files on gl-calcs). Details go to the log file
  `0-0_<run_id>.log` with `self.log.debug(...)`: settings, filetype order, every file, one line per
  uploaded variable. Counts for the per-file line and the summary are collected in
  `_loop_file_dataframes` (returns `filestats`) and `self.stats`. Do not use `print()`.

- **Errors and exit codes** (`dataflow/main.py`): the CLI exits with `EXIT_OK` (0), `EXIT_CANNOT_RUN`
  (1: `RunError` before the run starts, e.g. missing config/source folder, problems in the filetype
  configs (`ConfigError`) or a Windows path from `dirs.yaml` on Linux, or a crash) or `EXIT_PARTIAL` (2: files failed, database writes failed, or
  folders/files in the source folder could not be read).
  Folder checks happen in `_read_configs`/`_setdirs` *before* the output folder is created, because
  `os.walk` silently yields nothing for a missing folder. Each file runs in `_process_file` inside a
  try/except in `_varscanner`: a failing file is logged, listed in `4-0_*_failed_files.csv` and the
  run continues. There is **one batching `write_api` per run** (`_open_write_api`, closed in the
  `finally` of `_varscanner`), so reading the next file overlaps with uploading. Database writes
  are tracked by the write-api callbacks (`_on_write_success/_error/_retry`, background thread,
  guarded by `self._write_lock`); after closing, the points written are compared with the points
  sent for the whole run (`_check_run_writes`; `flush()` is a no-op in influxdb-client, so a
  per-file check is not possible). A write error other than HTTP 400/413/422 sets
  `writes['stop_uploads']` and the remaining files are not processed. Reading is faster than
  writing: before each write, `_wait_for_writes` waits while more than `_MAX_UNCONFIRMED_POINTS`
  points are unconfirmed (else the queue grew to minutes of writes and `close()` dropped its end
  after `max_close_wait`); no confirmation for `_MAX_WRITE_STALL` s also sets `stop_uploads`.
  After closing (not after Ctrl+C), `_check_db` counts in the database the points of every series
  the run wrote (`common/dbcheck.py`: `SentSeries` keeps the line head and timestamps per
  variable, one Flux `count()` per bucket over the run's time range, own client with a long
  timeout) and writes report `4-1_*_db_check.csv`; fewer points in the database than different
  timestamps sent, or a failed check, give exit code 2.
- **Per-variable loop performance**: collect report rows in lists (`_varscanner_rows`,
  `_filedata_details_rows`) and build the DataFrames once in `_store_info_csv`; never grow a
  DataFrame with `pd.concat` per row. Keep `multiply(gain)`/`add(offset)` even for 1/0: they make
  the uploaded field float64, and a different field type in InfluxDB would conflict. Each variable
  is a series (no copy of the frame) and is written as a list of line-protocol strings built by
  `_line_protocol` (module level in `main.py`), not as a DataFrame with tag columns. Its output
  must stay **byte for byte** what influxdb-client's `DataframeSerializer` builds from the old
  DataFrame (tags sorted by key, the client's escape tables, `''` tag written as `nan`, NaN/None
  tag left out, `str()` of the value, seconds cut like `int(ns / 1e9)`): when changing it, or
  when updating influxdb-client, compare with `data_frame_to_list_of_points` (as
  `_line_protocol_client` calls it) on real files and edge cases. One line = one write-api item =
  one point, which `points_sent` and `_count_points` rely on.

- **PageBuilder** (`dataflow/pagebuilder/`): Jinja2-based HTML report generation (filescanner/
  varscanner tables). Currently **not wired into the run** — the call sites in `main.py` are commented
  out.

### Important gotcha: dual import pattern

Most modules use a `try/except ImportError` (or bare `try/except`) that imports with relative
package paths (`from .filescanner...`) for the installed-CLI case and falls back to absolute
top-level paths (`from filescanner...`) for running directly from the source dir. When adding or
moving modules, update **both** import branches, or imports will break in one of the two run modes.

## Versioning

Version is the single source of truth in `pyproject.toml` (`[project].version`), read at runtime via
`single_source.get_version` (which regex-scans `pyproject.toml`, so the PEP 621 `[project]` table
works). Changes are documented in `CHANGELOG.md`. The default working
branch is `indev`; `main` is the release/PR target.
