# Changelog

## v1.0.0 | unreleased

### Shorter console output, details in the log file

The console showed every found file, every variable and many blank lines (e.g. 2,140 lines for 6
EddyPro files). The console now shows only what is needed to follow a run, the log file
`0-0_<run_id>.log` keeps the details (in `dataflow.common.logger`, `dataflow.main`,
`dataflow.filescanner.filescanner`).

- Console (level INFO): a short header (version, site/datatype/filegroup, source folder, bucket, dry
  run or upload, output folder), the number of files per filetype, two lines per file (`[n/N]`
  filename, then filetype, rows, period, time resolution and the number of variables uploaded,
  empty and not in the config), and a summary at the end (duration, files processed/skipped,
  variables). Format `HH:MM:SS message`, plain ASCII, so it also works in cron log files.
- Warnings (`WARNING:` prefix) only when something needs attention: skipped files (0 bytes, no
  valid timestamps, ignored filetype), a detected time resolution that differs from the filetype
  config, no files found, variables with units that are not in `units.yaml` (once per run), files
  that `FileTypeReader` could only read with its fallback for bad rows.
- Log file (level DEBUG): all settings, the available filetypes in the order they are checked,
  every found file with its filetype, one line per uploaded variable (raw name, field, units,
  measurement, number of values), one line per file with the variables without data. Variables
  that are not in the config are no longer listed one by one, they are in report
  `3-1_*_varscanner_vars_coverage.csv`. The logger name (run id) is no longer repeated on
  every line.
- Removed `dataflow.common.logblocks` (blank lines and spacer lines).
- No change to what is uploaded and no change to the CSV reports (`1-*`, `2-*`, `3-*`).

### Failures are now visible: errors per file, failed database writes, exit codes

Before, a run on gl-calcs could fail without anybody noticing: a missing folder gave an empty run,
one bad file stopped the run, failed database writes only went to stderr, and the exit code was
always 0 (in `dataflow.main`, `dataflow.common.logger`, `dataflow.local_run.calls`).

- **Exit codes** of the `dataflow` CLI, so cron and scripts can check a run: `0` all files processed
  (skipped files, e.g. 0 bytes, are not errors), `1` the run could not start or crashed, `2` the
  run finished but files failed or database writes failed. The last console line shows the exit
  code. `run_dataflow()` (local runs) returns the same code.
  ([#26](https://github.com/holukas/dataflow/issues/26))
- **Missing folders stop the run** with exit code 1 and a clear message, before an output folder is
  created ([#15](https://github.com/holukas/dataflow/issues/15)): missing folder with filetype
  configs or no `*.yaml` in it, missing source folder (e.g. mount not available after a reboot,
  wrong case of a folder name on Linux, year/month folder that does not exist yet), site or base
  folder not defined in `dirs.yaml`, and on Linux a Windows path from `dirs.yaml` (`F:\...`,
  `\\server\...`), which would otherwise be read as a relative folder below the working directory of
  cron. A source folder that exists but contains no matching files is still only a warning (exit
  code 0).
- **One bad file no longer stops the run** ([#12](https://github.com/holukas/dataflow/issues/12)):
  an error while reading, formatting or uploading a file is logged (console: one line; log file:
  the full traceback), the file is skipped and the run continues with the next file. Failed files
  are listed in the summary and in the new report `4-0_<run_id>_failed_files.csv` (only written if
  files failed). The reports `2-0_*` and `3-*` are now also written when the run stops early.
  Variables of a failed file that were written before the error stay in the database.
- **Failed database writes are reported** ([#13](https://github.com/holukas/dataflow/issues/13)):
  the write api now has success, error and retry callbacks. Failed batches are shown on the console
  and counted; the summary shows how many points were written and how many failed. Points that the
  write api dropped when closing (after `max_close_wait`) are counted as failed. Messages of the
  `influxdb_client` package go to the run log file instead of stderr.
- **Uploads stop when the database cannot be reached** or rejects all writes (no connection, wrong
  token, missing bucket, server error): the remaining files are not processed (listed as "not
  processed", exit code 2). Before, each file waited minutes for retries. Write errors that concern
  only the data of one file (HTTP 400, 413, 422, e.g. a field type conflict) do not stop the run.
- **Console output for cron** ([#26](https://github.com/holukas/dataflow/issues/26)): stdout and
  stderr are line-buffered and UTF-8 with `backslashreplace`, so lines appear in the right order in
  cron log files and non-ASCII characters cannot cause encoding errors.

### Same library versions on the server as in development

- The server now installs the library versions from `uv.lock` (e.g. pandas 3.0.3, numpy 2.4.6,
  influxdb-client 1.50.0): `uv export ... -o dist/constraints.txt` next to `uv build`, and
  `pipx install ... --pip-args="-c constraints.txt"` on gl-calcs. Before, pipx installed the newest
  versions at install time, which could differ from the tested ones (e.g. pandas 2 vs. 3). README
  install steps updated, including the global install in `/opt/pipx` used on gl-calcs.
  ([#16](https://github.com/holukas/dataflow/issues/16))
- The run log file lists the versions used: dataflow, Python, pandas, numpy, influxdb-client
  (line `versions: ...`).
- The version of dataflow is now read from the package metadata. In the installed package
  (pipx) the version was empty, because there is no `pyproject.toml` next to the installed code.
  ([#28](https://github.com/holukas/dataflow/issues/28))
- Removed the unused dependencies `flask` and `wcmatch`. `jinja2` (before installed via flask) is
  now listed directly, it is only used by `dataflow.pagebuilder`.

### Stable `freq` tag, report of units missing in `units.yaml`

In InfluxDB a point is identified by measurement, tags, field and time. A tag value that changes
between two uploads of the same data creates a second series with the same timestamps
([#14](https://github.com/holukas/dataflow/issues/14)).

- **`freq` tag:** the time resolution detected from the data is still used, except when the
  detection fails: short files (e.g. a logger file uploaded by cron while it has only a few rows)
  got `irregular` or `-only-single-record-`, and the same data uploaded later as a complete file got
  e.g. `10min`. In these cases, and when the detection methods disagree, the `freq` tag is now the
  time resolution from the filetype config (`data_raw_freq`). Complete files keep the same `freq`
  as before, so their series do not change. The detected value is still in report `2-0_*` (new
  column `freq_tag` with the value used as tag). The warning about a time resolution that differs
  from the config is now only shown when the detection found a different regular time resolution,
  not for short files.
- **Units missing in `units.yaml`:** a unit that is not a key in `units.yaml` gets
  `units=-not-defined-` and is still uploaded (the upload behavior is unchanged for now). Each run,
  also a dry run (`ingest=False`), now reports this:
  `3-2_<run_id>_units_missing.csv` (one row per unit: source of the unit, i.e. filetype config or
  file header, number of variables, all variable names, sites, filegroups, filetypes, measurements,
  period, an example file and what to fix) and column `units_missing` of
  `3-1_<run_id>_varscanner_vars_coverage.csv` (one row per variable). The console summary lists
  the missing units with the number of variables.
- **New helper `dataflow.local_run.units_report`**: combines the `3-1_*` reports of all runs below
  the runs folder into one table per unit and one per variable, and checks the `units:` of all
  filetype configs against `units.yaml` without reading data files:
  `uv run python -m dataflow.local_run.units_report --dirconf F:\dev\poet\configs`. On the configs
  of today it finds 15 units for 787 variables that are not in `units.yaml` (e.g. `g s-1`, `um`,
  `m3 m-3`, the placeholder `XXX`, and `umol m-2 s-2` for PPFD, probably a typo).
- The other provenance tags (`config_filetype`, `data_version`, `gain`, `offset`, `raw_units`,
  `filegroup`) stay tags: renaming a filetype or changing a gain or offset creates a new series by
  design (documented in CLAUDE.md).

### Variable loop: `ignore_between` fix and speed-ups

- `ignore_after` and `ignore_between` are now both applied when a variable has both settings.
  Before, only `ignore_after` was applied and the data in the `ignore_between` period was uploaded.
  ([#23](https://github.com/holukas/dataflow/issues/23))
- One batching database `write_api` for the whole run instead of one per file, so reading the next
  file overlaps with the upload of the previous one. Before, closing the `write_api` after each file
  waited for its queue (at least about one flush interval of 1 s per file).
  ([#40](https://github.com/holukas/dataflow/issues/40)) As a consequence, failed and unconfirmed
  database writes are checked once for the whole run (summary line `database: ...`), no longer per
  file: influxdb-client has no working `flush()`.
- Rows without a valid timestamp are removed with a boolean mask. Before, selecting the remaining
  rows by their labels returned k*k rows for a timestamp that occurs k times (removed again later as
  duplicates, but memory and time grew quadratically).
  ([#38](https://github.com/holukas/dataflow/issues/38))
- Columns with text are converted to numbers with one vectorized `pd.to_numeric` per column instead
  of one call per cell (about 30x faster), and the unused `convert_dtypes` step
  (`_convert_to_float_or_string`) is removed. ([#42](https://github.com/holukas/dataflow/issues/42))
- The tables for reports `2-0` and `3-*` are built once at the end instead of growing with
  `pd.concat` for every variable. ([#43](https://github.com/holukas/dataflow/issues/43), the
  FileScanner part is still open)
- Emptiness checks without copying data (`notna().any()` instead of `dropna().empty`).
  ([#45](https://github.com/holukas/dataflow/issues/45), partly; `multiply(gain)`/`add(offset)` are
  kept for gain 1/offset 0 because they make every uploaded field float64)
- Tested offline with a fake database client that records every write: on test files with duplicate
  timestamps, an invalid timestamp, text in a numeric column, an empty column and three filetypes,
  all 16 writes and the reports `2-0`, `3-0`, `3-1`, `3-3` are identical to before, except the data
  removed by `ignore_between`. Not measured: the speed gain (no database available).

### Faster upload: line protocol built once per variable

Before, each variable was written as a DataFrame with 15 tag columns, and influxdb-client built the
line protocol row by row in the calling thread. Now `dataflow.main` builds the lines itself
(`_line_protocol`): the tag part once per variable, then one line per value, and writes the list of
lines with the same batching `write_api`.
([#39](https://github.com/holukas/dataflow/issues/39))

- **The uploaded data is unchanged, byte for byte**: same tag order (sorted by key), same escaping
  (the client's own escape tables), same number format (`str()` of the value, `i` for integers),
  same timestamps (seconds, cut like the client), same quirks (an empty tag value is written as
  `nan`; a tag value that is NaN/None is left out). So no new series and no field type conflicts.
  The gain/offset series of rawfuncs (values that change between dates) are supported. Cases the
  code does not build itself (data that is not a number, a field named like a tag; none occur
  today) are still serialized by influxdb-client.
- Checked against influxdb-client's own serializer (`data_frame_to_list_of_points` with the
  arguments of the old write call): all writes of the EddyPro test files (with `ignore_*`,
  rawfunc gain/offset series and an int gain), 46 own cases (tag values with spaces, commas, `=`,
  quotes, backslashes, non-ASCII such as `°C` and `µmol m-2 s-1`, `''`, None, NaN, `-not-defined-`;
  NaN values, an all-NaN variable, very small and large floats, int and bool data, gain/offset
  series, time zones +1/0/-5/none, sub-second and pre-1970 timestamps) and 300 random cases: all
  identical. Reports `1-*`, `2-0`, `3-*` and the log are unchanged.
- The batches and point counts are unchanged: the write api still sends one item per line, so
  `points_sent` and the line counts of the write callbacks (`_count_points`) match (checked with the
  real batching `WriteApi`, HTTP replaced by a recorder: 855,425 of 855,425 points counted).
- Measured offline, 100 variables with 8640 rows (1 day at 10 s): building the data and lines
  85 ms -> 5 ms per variable; the whole `write()` call in the calling thread 116 ms -> 35 ms per
  variable (the rest is influxdb-client's batching of each line).
- No copies per variable any more: the variable is taken as a series of the file's DataFrame
  (`df[[col]].copy()` before), rows with NaN are removed only if there are any, and no tag columns
  are added. ([#45](https://github.com/holukas/dataflow/issues/45)) Intentionally not done:
  skipping `multiply(gain)`/`add(offset)` for gain 1/offset 0, because they make every uploaded
  field float64.

### File scanning: same files found on Windows and on gl-calcs

Some files were found on a Windows test run but not by the cron job on gl-calcs, or the other way
round (in `dataflow.filescanner.filescanner`, `dataflow.main.DataFlow._filescanner`,
`dataflow.filetypereader.funcs.get_conf_filetypes`).

- **Filename patterns are case-sensitive on Windows too**
  ([#19](https://github.com/holukas/dataflow/issues/19)): `fnmatch.fnmatch()` ignores case on
  Windows only, so e.g. `X_2024.DAT` matched the pattern `X_*.dat` on Windows but not on gl-calcs.
  `filetype_id`, `ignored_strings` and the `*.yaml` filetype configs now use
  `fnmatch.fnmatchcase()` on both systems, as on gl-calcs before; nothing changes for production
  runs. A file whose name differs from the pattern only by case is listed in report `1-2_*`
  (without filetype). `ignored_extensions` are compared lowercase, so e.g. `.PNG` and `.LOG` are
  now also skipped.
- **Files are scanned in sorted order** ([#20](https://github.com/holukas/dataflow/issues/20)):
  the order of `os.walk()` depends on the file system (NTFS on Windows, CIFS/NFS on gl-calcs), and
  it decided which files `-l FILELIMIT` kept and, for files with the same modification time (common
  after copying many files), which files `-n NEWESTFILES` kept. Subfolders and files are now walked
  in sorted order, and `-n` sorts files with the same modification time by name and path.
- **gzip filetypes work again** ([#17](https://github.com/holukas/dataflow/issues/17)): `.gz` was an
  ignored extension (since v0.20.0), so the about 20 filetypes with `filetype_gzip: true` (data
  until 2018, e.g. `CH-DAV_CR1000_T1_35m_*.csv.gz`) could never match. `.gz` files are now scanned
  if their name matches a `filetype_id` of the filegroup; other `.gz` files are still skipped.
- **Files with the same name in different folders are all processed**
  ([#18](https://github.com/holukas/dataflow/issues/18)): before, only the first one (in `os.walk`
  order) was uploaded and the others were not in any report. Files are now deduplicated by full
  path. A warning shows how many files share a name with a file in another folder, the log file
  lists them. Their data is uploaded in order of the path, so for the same timestamps the file
  processed last is the one that stays in the database.
- **Unreadable folders are reported** ([#25](https://github.com/holukas/dataflow/issues/25)):
  `os.walk()` skipped folders it could not list (e.g. no permission for the cron user) without a
  message. Such folders, and files whose size and date cannot be read, are now shown as warnings,
  listed in the new report `1-4_<run_id>_filescanner_unreadable.csv`, and the run ends with exit
  code 2.
- **File modification times are Swiss time on both systems**
  ([#35](https://github.com/holukas/dataflow/issues/35)): the column `filemtime` (reports `1-*`)
  and the filedate of filetypes with `filetype_dateparser: false` (e.g. the METEOSCREENINGTOOL and
  EddyPro Level-0 files) used the time zone of the computer. They now always use `Europe/Zurich`
  (CET/CEST), so a server in UTC gives the same times and filetypes as a Windows run. Nothing
  changes on a computer that already uses Swiss time. `-n NEWESTFILES` now sorts by the exact
  time instead of the text, so in the hour when daylight saving time ends (the clock shows
  02:00-03:00 twice) the newer file is kept.
- **Faster file scanning** ([#43](https://github.com/holukas/dataflow/issues/43),
  [#44](https://github.com/holukas/dataflow/issues/44)): the size and date of a file are read
  with the folder listing (`os.scandir`), on Windows without an extra request per file to the
  file system or network share; the results table is built once instead of cell by cell. Local
  test with 12,000 files on Windows: 8.3 s before, 0.8 s now, same results. `-l FILELIMIT` now
  stops the scan when enough files are found (before, the rest of the folder tree was still
  walked, and unreadable folders there still gave exit code 2).
- Reports `1-*`: files of `-ICOSSEQ-` filetypes now show `-ICOSSEQ-` in column `special_format`
  (before `False`; one item of [#29](https://github.com/holukas/dataflow/issues/29)).

### Faster and more robust reading of data files

Changes in `dataflow.filetypereader.filetypereader.FileTypeReader`. Tested offline: old and new
reader on 874 file/filetype pairs (all sample files in `filetype_docs`, plus 22 broken copies of
real files), and dry runs (`ingest=False`) of 3 filegroups with broken files.

- **c engine first** ([#41](https://github.com/holukas/dataflow/issues/41)): `pd.read_csv` now
  tries the c engine (with `low_memory=False`) before the python engine. Regular files are read
  about 4× faster (a TOA5 file with 17,000 rows: 0.10 s instead of 0.38 s, with 1.4 million rows:
  8 s instead of 38 s); all 874 file/filetype pairs took 65 s instead of 123 s, because the old
  `-ALTERNATING-` logger files (rows of different lengths, so pandas skips lines) still use the
  python engine. The data are the same as before (values, dtypes, index) for all regular files.
  On broken files the two engines differ (lines glued together or broken quotes: the python
  engine skips such lines, the c engine keeps them and can even return whole columns as NaN),
  so the result of the c engine is only used if pandas gave no warning and no text value contains
  a quote, the delimiter or a line break; otherwise the file is read with the python engine as
  before.
  Files with NUL bytes are read by the c engine (as intended by the old fallback for NUL bytes,
  which no longer triggered since Python 3.11): a value right before NUL bytes is now kept, a
  value after NUL bytes is NaN as before.
- **Narrower retry for broken first rows** ([#12](https://github.com/holukas/dataflow/issues/12),
  rest): the `ValueError` retry of the python engine keeps the configured `data_skiprows` and adds
  rows 0 and 1 (it replaced them before), and is only used for files without header rows (the case
  it was written for; with header rows it would skip the header). If the retry also fails, the
  error says so. A file with the wrong encoding (`UnicodeDecodeError`) is no longer retried, the
  error names the configured `data_encoding`.
- **Invalid timestamps no longer fail the file** (#12, rest): `YEAR0+MONTH1+DAY2+HOUR3+MINUTE4`
  turns invalid dates (e.g. MONTH=13, February 30) into NaT, these rows are dropped (HOUR=24 is
  the next day 00:00, as before). `YEAR+DOY+TIME` no longer fails when a garbled line puts text
  into these columns.
- **Fix: NABEL files could not be read at all** with pandas 3 (`Cannot specify both 'axis' and
  'index'/'columns'` in `_build_timestamp`, all `YEAR0+MONTH1+...` filetypes of CH-DAV
  `13_meteo_nabel`). Found by the comparison on the sample files.
- **Dropped rows are counted** ([#22](https://github.com/holukas/dataflow/issues/22), reading
  part): lines that pandas skips (too many fields, broken quotes) and rows with a missing or an
  invalid timestamp are counted and logged (log file: counts, line numbers and the first invalid
  values; console: a warning from 5% or 100 rows). Before, skipped lines only went to stderr as
  `ParserWarning`, invalid timestamps were not reported. The counts are available as
  `FileTypeReader.get_read_stats()` (not yet in report `2-0_*`).
- **`local_run.py` reports failed filegroups** ([#36](https://github.com/holukas/dataflow/issues/36)):
  each process now ends with the exit code of `run_dataflow()` (new
  `dataflow.local_run.calls.run_dataflow_process`), and `local_run.py` lists the filegroups with a
  non-zero exit code and exits with the highest one.

### New CLI options `--dry-run` and `--test-upload`

- `--dry-run`: scans and reads all files and writes all reports (e.g. the missing-units reports
  `3-1_*`/`3-2_*`), but writes nothing to the database. Before, a run without upload was only
  possible with `local_run.py` (`ingest=False`). Use it to test a new version on gl-calcs with the
  cronjob arguments, and for the units scan of all sites on gl-calcs.
- `--test-upload`: uploads to the test bucket `a` (as `testupload=True` in `local_run.py`).
- A dry run (CLI `--dry-run` or `ingest=False`) no longer creates a database client and no longer
  reads the database settings (`dbconf.yaml`), so it can also run where the database settings are
  not available. Before, the client was created but not used (one item of
  [#29](https://github.com/holukas/dataflow/issues/29)).

### Small fixes and cleanup

- **Database client timeout** ([#46](https://github.com/holukas/dataflow/issues/46)): 60 s per
  request instead of about 16 min, so a hung request no longer blocks a cron job for a quarter of an
  hour before it is retried. `max_close_wait` (5 min) is now set explicitly; points not confirmed
  by then are still counted as failed.
- **Negative time zone offsets** (`data_timestamp_timezone_offset_to_utc_hours`, #29) no longer
  crash (before: `UTC--1:00`); fractional offsets (e.g. `5.5`) work too. Offsets of `+1` give the
  same timestamps as before.
- **Time resolution** (#29): when all three detection methods find a time resolution but disagree,
  the result from the full data is used. Before, it stayed empty (the `freq` tag then fell back to
  `data_raw_freq`).
- **Run id without `-y`** (#29): the run folder now ends in `_ALL-ALL` instead of `_None-ALL`.
- **The log file is closed at the end of a run** (#29), so its file handle is released (e.g. when
  `local_run.py` runs several filegroups in one process).
- **Position indices** ([#32](https://github.com/holukas/dataflow/issues/32)): a field with fewer
  than three `_` parts (e.g. `RECORD`, or a typo) is now noted in the log file instead of a bare
  `except: pass`. Tags are the same as before.
- **Removed dead code** ([#33](https://github.com/holukas/dataflow/issues/33)): `_collect_var_info`,
  `_check_varscanner_work`, the unused list of empty variables, an unreachable branch, and unused
  attributes in `FileTypeReader` and `special_format_alternating.py`. `pagebuilder/` stays.
- Configs repo: the generic EddyPro L0 filetype no longer uploads `TIMESTAMP_START` as a variable
  ([#47](https://github.com/holukas/dataflow/issues/47)); existing values stay in the database
  until they are deleted.
- Tested offline with the fake database client: the uploads are identical to before (except the
  `TIMESTAMP_START` variable of #47).

### `-ICOSSEQ-`: no more lost rows when two locations share a timestamp

`-ICOSSEQ-` files (CH-DAV profile `30_profile_ghg` and chambers `40_chambers_ghg`, IRGA and QCL)
have one row per location. When two locations had a row with the same timestamp (e.g. logged in
the same second at a location switch), only the row of the last location was kept and the values
of the other locations at that timestamp were not uploaded. These rows are now combined into one
row per timestamp, so all values are uploaded (in `special_format_icosseq`,
[#27](https://github.com/holukas/dataflow/issues/27)).

- Files without shared timestamps give exactly the same data as before.
- If one location has more than one row with the same timestamp, the last row in the file is kept
  (as before for all files, but now in file order).
- Uploading files again adds the values that were missing; existing values are overwritten with
  the same values (same series, no new tags).

### Rows and values lost while reading and cleaning are in report `2-0`

Before, rows removed while cleaning a file were not counted anywhere: a garbled block of lines
could leave a gap in the database that neither the log nor the reports showed
([#22](https://github.com/holukas/dataflow/issues/22), rest; the reading part was done before).

- Report `2-0_*` has new columns per file and dataframe: `read_engine`, `read_rows`,
  `read_lines_skipped`, `read_timestamp_missing`, `read_timestamp_invalid` (counts of the whole
  file) and `clean_rows_duplicate_timestamp`, `clean_rows_bad_removed` (`data_remove_bad_rows`),
  `clean_values_not_numeric` (counts of the dataframe). `n_datarows` is the number of rows left.
- Log file: one line per file for each count that is not zero, values that are not numbers per
  column.
- Console: a warning when 5% of the rows or 100 rows have a duplicate timestamp, or when 5% or 100
  values of a variable in `data_vars` are not numbers (as for rows lost while reading). Text in
  columns that are not uploaded and rows removed by `data_remove_bad_rows` are not warned about.
- The uploaded data does not change.

### Filetype configs are checked when they are loaded

Before, a missing key in a filetype config raised a `KeyError` in the middle of a run, at the
first file of that type, and a misspelled optional key was not noticed at all. Two files with the
same filetype name silently replaced each other
([#24](https://github.com/holukas/dataflow/issues/24)).

- All filetype configs of the filegroup are checked before any file is read. Problems stop the run
  with exit code 1 and one message that lists all of them, e.g.:
  ```
  ERROR: dataflow ch-ls2 processed 20_ec_fluxes cannot run: 3 problems in the filetype configs in ...:
    PROC-EDDYPRO-FLUXNET-CSV-L0-30MIN: unknown setting(s) data_skiprow (misspelled?) in PROC-EDDYPRO-FLUXNET-CSV-L0-30MIN.yaml
    PROC-EDDYPRO-FLUXNET-CSV-L0-30MIN: missing setting(s) data_na_values in PROC-EDDYPRO-FLUXNET-CSV-L0-30MIN.yaml
    PROC-EDDYPRO-FLUXNET-CSV-L0-30MIN: data_vars BOWEN: missing measurement
  ```
- Checked: required settings (e.g. `data_na_values`, `data_timestamp_column`, `data_raw_freq`),
  unknown settings (misspelled), `field`/`units`/`measurement` of each variable and unknown
  variable settings, `filetype_valid_from`/`_to` (date and time, in the right order),
  `data_special_format`, `data_raw_freq` (a list only for `-ALTERNATING-`), the time zone offset,
  one filetype per file and no filetype name twice.
- Optional settings that switch something off (e.g. `filetype_gzip`, `data_skiprows`,
  `data_special_format`, `data_remove_bad_rows`) get a default (off, `data_encoding: utf-8`) when
  they are missing.
- The whole filegroup stops, not only the filetype with the problem: otherwise its files could
  match a more generic filetype and be uploaded under the wrong names (e.g. the CH-LS2 MGA4 files).
- All 164 filetype configs of Dec 2026 pass the check and are loaded exactly as before.
- `dataflow.local_run.units_report` skips folders with config problems and prints them.

### Rawfuncs: gain and offset before the calculation, clear errors

[#21](https://github.com/holukas/dataflow/issues/21). Nothing changes for the current configs: the
results of all 21 filetypes with rawfuncs are bit-identical to before, and so are their tags.

- **Gain and offset of the raw inputs are applied before the calculation**, the calculated
  variable gets gain 1 and offset 0. Before, the result was scaled with the gain/offset of the raw
  variable, e.g. `LW_IN = (σT⁴ + LW_IN_RAW) · gain` instead of `σT⁴ + gain · LW_IN_RAW`; the same
  for SWC from SDP and for the O2 correction. All these inputs have gain 1 and offset 0 today.
- `apply_gain_between_dates` / `add_offset_between_dates` work without an explicit `gain` /
  `offset` (default 1 / 0, before a `KeyError`).
- SWC that cannot be calculated because the depth is missing in the field name is now a warning
  (before: skipped without a message).
- Clear errors (the file fails, the run continues) instead of an `AttributeError` or a silent
  overwrite: a site-specific rawfunc (`correct_o2`, `calc_swc`) for another site, an unknown
  rawfunc, an SWC field without `SDP` (the SWC variable would replace its input), a CH-FRU SWC
  depth below 1.2 m (before a `print` and a `KeyError`).
- A file whose rawfunc variables are all skipped (no data, no depth) no longer fails.

### Filedate from the filename: the date part has the length of the format

The filescanner parsed the filedate from the first `len(filetype_dateparser) + 2` characters of the
filename. This was right only for formats with exactly one `%Y` (4 digits for 2 characters)
([#30](https://github.com/holukas/dataflow/issues/30), in `dataflow.filescanner.filescanner`,
`dataflow.filetypereader.funcs`).

- The filedate is now parsed from the first `n` characters of the filename, where `n` is the length
  of a date written with the format (`filedate_length()`, e.g. 22 for `DAV_Meteo_NABEL_%y%m%d`). The
  filename can go on after the date part, as before (e.g. `Davos10Min-%Y%m%d-` for
  `Davos10Min-20231201-0001.dat`).
- Formats that did not work before now work: `%y` or no year with something after the date
  (`YS_%y%m%d` for `YS_231201_v2.dat`), `%j` (`DOY_%Y%j.dat`), `%b` (`MON_%d%b%Y.txt`). A format with
  `%j` and text after it could give a wrong filedate without an error, e.g. `DOYS_%Y_%j` read
  `DOYS_2023_335_a.dat` as day 33 (2023-02-02) instead of day 335.
- Same filedates and filetypes for all 164 filetype configs of Dec 2026 (all use `%Y`, `%m`, `%d`,
  `%H`, `%M`, and once `%y`). Only difference: `DAV_Meteo_NABEL_%y%m%d.CSV` (the only format
  without `%Y`) now also matches filenames that go on after `.CSV`, e.g.
  `DAV_Meteo_NABEL_190101.CSV_0001.CSV`. Real files end with `.CSV`, they get the same result.
- Config check (exit code 1 before any file is read): `filetype_dateparser` must be `false`,
  `get_from_filepath`, a format or a list of these. Formats can use only `%Y %y %m %d %H %M %S %j
  %b %%` (fixed width; `%B`, `%f`, `%z` etc. have no fixed width), each at most once (a second `%Y`
  made `strptime` raise an error that stopped the whole run).
- Config check: `data_vars_from` cannot be used for files without header rows
  (`data_headerrows: false`). For these files the column names come from the order of `data_vars`,
  and the `data_vars` built from `data_vars_from` / `data_vars_select` do not keep the column order
  of the file. Today only files with header rows use `data_vars_from`.

### What is defined and what not: new reports, scan script and HTML page for local tests

Report `3-3` had one row per variable and file, without the filename, and ten columns that only
said `-not-greenlit-`. Variables without data were not listed, and nothing showed the variables of
the config that are missing in the files (in `dataflow.main`, `dataflow.filescanner.filescanner`,
`dataflow.common.unitsreport`, new `dataflow.local_run.scan_files_vars` and
`dataflow.local_run.report_html`).

Reports of a run (folder and names as before):

- `1-0_*_filescanner.csv`: new column `no_filetype_reason`: no `filetype_id` matches the name, or
  the filetypes whose `filetype_id` matches and why they do not fit (filedate outside the valid
  range, no filedate from the format, not in a `Level-0` folder).
- `1-1_*_filescanner_filetypes.csv` (was: files with filetype, which are in `1-0`): every filetype
  of the config with the number of files it matched and a status (`ok`, `no files`, `not valid in
  period`, `ignored`).
- `1-2_*_filescanner_filetype_not_defined.csv`: files without filetype, one row per name pattern
  (every digit as `#`) with number of files, reason, first and last mtime, folders and an example
  file, to write the `filetype_id` of a new filetype. The files themselves are in `1-0`.
- `1-3_*_filescanner_skipped.csv` (was: files of ignored filetypes, which are in `1-0`): files
  skipped because of their extension or name, with the reason.
- `3-0`: two new columns, `filename` and `n_values`.
- `3-1_*_varscanner_vars_coverage.csv` (was: unique variable names, which are in `3-0`): every variable of `data_vars` and every column of the
  files read, per filetype, also columns without data. Status `ok`, `not in config` (not
  uploaded), `not in files`, `no data`, `in some files`; number of files, files with data, values,
  first and last date (UTC), first and last file; units of the config and the file header, the
  unit looked up in `units.yaml` and where it is from, the units missing in `units.yaml`, and a note
  when the config unit differs from the file header. Not for `-ICOSSEQ-`.
  `data_vars` is a whitelist, so only `not in config` and `units_missing` count as 'to check';
  `not in files`, `in some files`, `no data` and `units_note` are information.
- `3-2_*_units_missing.csv` (was `3-4`): units not in `units.yaml`, one row per unit.
- A run stopped with Ctrl+C (or another interrupt) ends with exit code 1 and logs it; before, it
  logged exit code 0. Points that were sent but not confirmed by the database always give exit
  code 2, also when the check after closing the connection did not run.
- Removed `3-3` (variables not in the config) and `3-5` (units not in `units.yaml`, per variable):
  both are rows and columns of `3-1`. `dataflow.local_run.units_report` now reads `3-1`.
- Reports of a run now: `0-0` log, `0-1` HTML page (local tests), `1-0` files, `1-1` filetypes,
  `1-2` files without filetype, `1-3` skipped files, `1-4` unreadable folders and files, `2-0` data
  per file, `3-0` variables per file, `3-1` config vs files, `3-2` units not in `units.yaml`, `4-0`
  failed files.
- Log and console: the configs folder (`configs:`) after `output:`. Each found file is listed once in the log
  ('Found file #n ... -> filetype'). Dry runs: the warning about units not in `units.yaml` says
  "would be uploaded".

Local tests:

- `dataflow.local_run.scan_files_vars`: dry runs for one site or all sites (raw) and given or all
  filegroups, first 50 rows of each file (`--nrows`), `--files-only` reads no file. One job per
  filegroup and year: `-y` takes years, ranges, an open range (`-y 2020-`) or `all` (year folders
  on the server), `-p` runs jobs in parallel. Output: one folder per call,
  `runs/<site>/<datatype>/DF-<date-time>_<years>_<mode>/` (mode `files-only` or `dry-run`), with the
  combined reports of all jobs (`dataflow.local_run.scan_combine`: `1-1`, `1-2`, `3-1`, `3-2` added
  up over the years, the others stacked, a jobs table with links, the console lines of all jobs)
  and one HTML page, and one folder per job inside it, `<filegroup>_<year>/`. The console shows one
  line per job and the combined lists once. `--upload` / `--test-upload` upload with the same layout (all rows,
  time resolution detected, a confirmation unless `--yes`; `--nrows` uploads only the first rows of
  each file, e.g. for a test upload, not with `--upload --replace`; `-p` runs uploads in parallel), after a check of the database
  (connection, bucket, retention). `--replace` first deletes, per filegroup, the whole range of the
  call in the bucket (tags `site` and `filegroup`; all data without `-y` or with `-y all`, from a
  year on with `-y 2020-`, else the years or month in UTC, `dataflow.local_run.batch_db`) and
  lists the deletes in report `0-3`. Jobs come from the configs: sites and filegroups without a
  configs folder are not scanned.
- `dataflow.local_run.check_db`: series, points, first and last time per filegroup of a site in a
  bucket (Flux, read only), and a marker point to test `--replace` in the test bucket. The README
  describes the test.
- `dataflow.local_run.report_html`: one HTML page per run folder, `0-1_<run id>_report.html`, with
  all reports and the log, and a list of the variables not in the config (from `3-1`)
  (navigation, filter and sort, 'Only to check', copy buttons, the new
  variables as a `data_vars` draft, works offline). Written by `scan_files_vars` after each job,
  or built for existing run folders.
- `DataFlow` arguments (not on the CLI): `dir_out` (the run folder itself), `scan_only` (scan for
  files and write reports `1-*`, read no file) and `detect_freq=False` (no time resolution detection, the `freq` tag is `data_raw_freq`;
  only for dry runs, raises `RunError` with `ingest=True`). `scan_files_vars` uses all three.
- `out_dataflow` in `dirs.yaml` (configs) is now the tests folder for all local runs.

### Planned: fixes from the code audit (open issues, milestone v1.0.0)

A read-only audit of commit `19c24d5` found the following problems. Each one has a GitHub issue
labelled `severity: high`, `severity: medium` or `severity: low`; small, low-risk changes are also
labelled `quick win` (marked *quick* below). Move each item to the list of changes above when it is
fixed.

High:

- [#14](https://github.com/holukas/dataflow/issues/14) (rest) Units missing in `units.yaml`: decide
  after a scan run with the new units report whether such variables are skipped; then fix
  `units.yaml` and clean up the existing `-not-defined-` series in the database

Medium:

- [#48](https://github.com/holukas/dataflow/issues/48) `can_be_used_by_filescanner` has no effect:
  filetypes set to `false` are still uploaded (needs a decision)

Low:

- [#31](https://github.com/holukas/dataflow/issues/31) Dual import pattern: source runs depend on the
  installed package
- [#34](https://github.com/holukas/dataflow/issues/34) NAS snapshot or hidden folders may be walked
  on the Linux mount (check first)
- [#37](https://github.com/holukas/dataflow/issues/37) Check the production output folder in
  `dirs.yaml` (configs repo) (*quick*)

## v0.23.0 | 5 Nov 2026

### New filetype settings: priority and reuse of `data_vars`

Needed for sites with more than one EddyPro output file of the same type, e.g. CH-LS2: the open-path
IRGA and the MGA4 laser (COS and N2O) are calculated in separate EddyPro runs. All these files match
the generic filetype `PROC-EDDYPRO-FLUXNET-CSV-L0-30MIN`, so variables with the same name (e.g. `FC`)
overwrite each other in the database. All new settings are optional, existing filetypes are not
affected (in `dataflow.filetypereader.funcs.get_conf_filetypes`).

- `filetype_priority` (default `0`): filetypes with a higher priority are checked first. The
  filescanner assigns the *first* matching filetype to a file, so a specific filetype (e.g. one
  EddyPro run of one site) must be checked before a generic filetype that also matches the file.
- `data_vars_from`: name of another filetype in the same folder, its `data_vars` are used as base.
- `data_vars_select`: list of patterns (e.g. `['FC', 'FC_*', 'CO2*']`), only base variables that
  match one of the patterns are kept.
- `data_vars_field_suffix`: appended to the variable name of all variables without an explicit
  `field`, e.g. with `_MGA4` the raw variable `FC` is uploaded as `FC_MGA4`.
- Explicit `data_vars` entries in the same filetype add to or replace the selected base entries.
- Filetype config files are now read in sorted order. Before, the order depended on the order of
  `os.walk` and could differ between Windows and Linux.

### Other changes

- Check if dataframe is empty now includes `.dropna(how='all')`, done after formatting the data (in
  `dataflow.main.DataFlow._loop_file_dataframes`). Only dataframes where *all* values are missing
  are skipped. Using the `dropna` default (`how='any'`) would skip the complete file if it contains
  at least one all-NaN column, because then every row has a missing value.
- Removed a duplicate, unreachable `elif self.access == 'mount'` branch in
  `dataflow.main.DataFlow._set_outdir`. No change in behavior: `mount` still writes to
  `out_dataflow_mount`, all other access types to `out_dataflow`.

## v0.22.0 | 19 Jun 2026

- Switched dependency management and build tooling from `poetry` to [`uv`](https://docs.astral.sh/uv/).
  The project is now built with `uv build` (using the `hatchling` build backend) instead of
  `poetry build`. Dependencies are locked in `uv.lock`.
- Updated the required Python version from `>=3.9,<3.11` to `3.12` (pinned via `.python-version` and
  `requires-python`).
- Converted `pyproject.toml` to the PEP 621 `[project]` format. The console script entry point is now
  `dataflow.main:main`.
- Removed the now-obsolete `poetry.lock` and `environment.yml` (`conda`) files.

## v0.21.1 | 5 Sep 2024

- Fixed bug: output file that contains variables that were not greenlit was not created correctly (
  `dataflow.main.DataFlow._store_info_csv`)

## v0.21.0 | 8 Jul 2024

- Added new function to parse position indices for specific variables. In the config files, the
  setting `parse_pos_indices` can be set for single variables where position indices are available.

## v0.20.1 | 4 Jul 2024

- Fixed release

## v0.20.0 | 4 Jul 2024

- This is a major update that refactors many parts of the code
- Removed: `dbc-influxdb` dependency, required functionality is now directly built into `dataflow`
- Adjusted how `.read_csv()` reads data files, to comply with current pandas requirements. For all filetypes, the
  timestamp is now built in a separate step after reading the file, never during
  reading. (`dataflow.filetypereader.filetypereader.FileTypeReader._add_timestamp`)
- Refactored the way `rawfunc` is handled. `rawfunc` variables are now created and added to the main dataframe before
  looping through the main dataframe. This means that `rawfunc` variables are now handled like the variables from the
  data files. All relevant tag entries are adjusted during the execution of the respective `rawfunc`.
- Uploading to the database does not require the Python dependency `dbc-influxdb` anymore. `dataflow` uses its own
  uploading routine. This was necessary to guarantee faster execution and cleaner code.
- Added new function to apply gain between two dates (`dataflow.rawfuncs.common.apply_gain_between_dates`)
- Added new function to add offset between to dates(`dataflow.rawfuncs.common.add_offset_between_dates`)
- Added new rawfunc to correct O2 measurements using temperature, used at
  site `CH-CHA` (`dataflow.rawfuncs.ch_cha.correct_o2`)
- `gain` is now set to `1` as a float if not specifically given, before it was an integer
- Added new database tag `offset`
- Added new database tag `site`

## v0.12.2 | 11 Jun 2024

### Changes

- Run ID now also includes nanoseconds to better differentiate between (many) log files of runs that were started in
  parallel (`dataflow.common.times.make_run_id`)
- Added parameter to add an optional `suffix` to Run ID
- Updated `dbc-influxdb` dependency to `v0.11.3`

## v0.12.1 | 21 May 2024

### Changes

- Variables are now strictly converted to `float`, because the automatic detection of datatypes confused the database
  which lead to values being skipped because `int` was expected but `float` was
  delivered (`dataflow.main.DataFlow._to_numeric`)
- Columns of `objects` type are now officially
  excluded `infer_objects=False` (`dataflow.main.DataFlow._convert_to_float_or_string`)

## v0.12.0 | 7 May 2024

### Handling old meteo files

- In the `configs` it is now possible to define multiple IDs that identify good data rows. In `dataflow` this is now
  handled accordingly.
- In the `configs`, this is done by specifying e.g. `data_keep_good_rows: [ 0, [ 102, 103 ], [ 202, 203 ] ]`, which
  means that all data rows that start with either `102` or `103` are kept and use variable info in `data_vars`,
  and `202` or `203` use the variable info given in `data_vars2`.
- In case single integers are given instead of a list, then all records that start with that integer are kept. For
  example, `data_keep_good_rows: [ 0, 102, 202 ]`, which means that all data rows that start with `102` are kept and use
  variable info in `data_vars`, and all data rows that start with `202` use the variable info given in `data_vars2`.

### Additions

- Added new function to calculate soil water content `SWC` from `SDP` variables measured at the site `CH-CHA`. The
  function to do the calculation was taken from the previous MeteoScreening tool. Conversions for other sites follow
  later. (`dataflow.rawfuncs.ch_cha.calc_swc_from_sdp` and `dataflow.main.DataFlow._execute_rawfuncs`)
- After reading the data file, all rows that do not contain a timestamp are now
  removed. This is the case e.g. for the file `CH-CHA_iDL_BOX1_1min_20160930-1545.csv.gz` that contains the
  string `ap>0.004216865` in the 3rd row of the timestamp column. (`dataflow.main.DataFlow._varscanner`)

### Changes

- Updated date offsets to be compliant with new versions of `pandas` (
  see [here](https://pandas.pydata.org/docs/user_guide/timeseries.html#dateoffset-objects)). (
  `dataflow.common.times.timedelta_to_string`)
- Adjusted check for missing IDs due to the new option in `data_keep_good_rows` as described
  above (`dataflow.main.DataFlow._check_special_format_alternating_missed_ids`)
- Updated detection of good rows for special format alternating, it can now handle multiple IDs that mark good
  rows (`dataflow.filetypereader.special_format_alternating.special_format_alternating`)

### Bugfixes

- Fixed `EmptyDataError` bug when reading compressed `gzip` files that have filesize zero when uncompressed. This
  error occurs when completely empty files are gzipped. In this case, the filesize of the compressed file is > 0.
  When the script then tries to uncompress the file, the exception `pd.errors.EmptyDataError` is raised. There are now
  more checks implented to avoid empty dataframes. (`dataflow.filetypereader.filetypereader.FileTypeReader._readfile`)

## v0.11.4 | 2 Mar 2024

- Updated `dbc-influxdb` to v0.11.1

## v0.11.3 | 1 Mar 2024

- Added new method to harmonize time string representations when inferring the time resolution. Necessary because
  pandas outputs the time string for one-minute data as `min`, but dataflow prefers to
  use `T`. (`dataflow.common.times.DetectFrequency.harmonize_timestring`)
- Change in environment: now using `conda` env with specific Python version `3.9.18`. `poetry` is still used for
  dependency management but is now directly installed in the `conda` env. Before `poetry` was installed at system
  level with the system level Python `3.9.7`. This setup has the advantage that the script is now completely
  independent from the Python version installed at system level.
- Added `environment.yml` for creating a complete `conda` environment which includes the required Python version
  and all required packages.

## v0.11.2 | 23 Feb 2024

- Updated packages to newest versions:

  ```
  > poetry update
  
  Updating dependencies
  Resolving dependencies...
  
  Package operations: 0 installs, 16 updates, 0 removals
  
    • Updating typing-extensions (4.8.0 -> 4.9.0)
    • Updating certifi (2023.7.22 -> 2024.2.2)
    • Updating markupsafe (2.1.3 -> 2.1.5)
    • Updating numpy (1.26.0 -> 1.26.4)
    • Updating pytz (2023.3.post1 -> 2024.1)
    • Updating setuptools (68.2.2 -> 69.1.0)
    • Updating tzdata (2023.3 -> 2024.1)
    • Updating urllib3 (2.0.4 -> 1.26.18)
    • Updating blinker (1.6.2 -> 1.7.0)
    • Updating importlib-metadata (6.8.0 -> 7.0.1)
    • Updating influxdb-client (1.37.0 -> 1.40.0)
    • Updating jinja2 (3.1.2 -> 3.1.3)
    • Updating pandas (2.1.0 -> 2.2.0)
    • Updating werkzeug (2.3.7 -> 3.0.1)
    • Updating wcmatch (8.5 -> 8.5.1)
  ```

## v0.11.1 | 3 Feb 2024

- Fixed bug in `rawfuncs` (`dataflow.main.DataFlow._execute_rawfuncs`)

## v0.11.0 | 2 Jan 2024

### Major change

`FileScanner` (FS) and `VarScanner` (VS) are no longer executed separately, but always sequentially. This way
more processes can be started in parallel.

FS searches for files and tries to assign a filetype to each found file, then VS uploads data to the database,
file-by-file. The connection to the database is established before VS is started.

I did some tests on how to handle data that are stored in a great number of raw data files. I found that the best
solution seems to be to handle data file-by-file. The approach to first read in all files of a specific filetype
to one single dataframe (with all file data merged) and then upload data from that large dataframe caused
memory issues. Some high-resolution raw data files (1SEC) simply have too many records over the course of a
year and the test computer ran out of memory. Handling data uploads file-by-file avoids memory issues.

### Other changes

- Added `FileTypeReader` class which was originally implemented in `dbc-influxdb`. I think it makes
  more sense to include it in `dataflow`. (`dataflow.filetypereader.filetypereader.FileTypeReader`)
- Now using `skip_blank_lines=False` instead of `skip_blank_lines=True` when reading with `.read_csv()`.
- Added variable suffix `-PRF-QCL-` for special format `-ICOSSEQ-` if the data originated from the QCL profile
  measurements. The non-QCL profile variables still have the same
  suffix `-PRF-`. (`dataflow.filetypereader.special_format_icosseq.special_format_icosseq`)
- Added class `DetectFrequency` to detect the time resolution of time series automatically. This class is based on a
  similar implementation in the `diive` library. (`dataflow.common.times.DetectFrequency`)

## v0.10.3 | 8 Dec 2023

- Update: `dbc-influxdb` version was updated to `v0.10.2`

## v0.10.2 | 8 Dec 2023

- Fixed bug in imports

## v0.10.1 | 8 Dec 2023

- Downgraded `urllib3` package to version `1.26.18` because versions >2 require OpenSSL v1.1.1+ but on the
  target system OpenSSL v1.0.2 is installed which cannot be updated. `yum install` on this Linux system only
  finds v1.0.2.

## v0.10.0 | 8 Dec 2023

### Calculate raw data variables from other raw data

It is now possible to calculate variables from available data. This is sometimes necessary, e.g., when data
were recorded with erroneous units due to a wrong calibration factor, or when not the final, required measurement
was stored such as `SDP` instead of `SWC`.

- New function to calculate soil water content `SWC` from `SDP` variables, at the time of this writing
  this is possible for the site `CH-FRU`. The function to do the calculation was taken from the
  previous MeteoScreening tool. Conversions for other sites follow later. (`rawfuncs.ch_fru.calc_swc_from_sdp`)
- New function to calculate Boltzmann corrected long-wave radiation (variable `LW_IN` and `LW_OUT` in `W m-2`) from
  temperature from radiation sensor in combination with *raw* LW_IN measurements from the
  sensor. (`rawfuncs.common.calc_lwin`)
- These calculations have to be defined directly in the `configs`.
- The general logic is that all variables required for a specific `rawfunc` are first collected in a dedicated
  dataframe, and then the new variables are calculated.

#### Examples

##### Calculate `SWC` from `SDP` for site CH-FRU

Here are the settings in the `configs`:
`Theta_11_AVG: { field: SDP_GF1_0.05_1, units: mV, gain: 1, rawfunc: [ calc_swc ], measurement: SDP }`

The name of the `SWC` variable will accordingly be `SWC_GF1_0.05_1`.

##### Calculate Boltzmann corrected `LW_IN` from raw units

Here are the settings in the `configs`:
`LWin_2_AVG: { field: LW_IN_RAW_T1_2_1, units: false, gain: 1, rawfunc: [ calc_lw, PT100_2_AVG, LWin_2_AVG, LW_IN_T1_2_1 ], measurement: _RAW }`
`PT100_2_AVG: { field: T_RAD_T1_2_1, units: degC, gain: 1, rawfunc: [ calc_lw, PT100_2_AVG, LWin_2_AVG, LW_IN_T1_2_1 ], measurement: _instrumentmetrics }`

This means that function `calc_lw` uses temperature variable `PT100_2_AVG` and recorded variable `LWin_2_AVG` to
calculate the new variable `LW_IN_T1_2_1`. Note that both variables that are required for the `calc_lw` function
(`LWin_2_AVG` and `PT100_2_AVG`) have the same `rawfunc:` setting.

### Other

- Addition: `FileScanner` now raises a warning if not all required keys are available as column in
  the filescanner dataframe. To solve this warning, the required key must be initialized as
  column then `filescanner_df` is first created in `filescanner.filescanner.FileScanner._init_df`.
  If the key is not in the dataframe, then pandas raises a future warning due to upcasting, more details:
    - future warning: https://pandas.pydata.org/docs/whatsnew/v2.1.0.html#deprecations
    - https://pandas.pydata.org/pdeps/0006-ban-upcasting.html
- Change: Removed arg `mangle_dupe_cols` when using pandas `.read_csv()` (deprecated in pandas)
- Update: `dbc-influxdb` version was updated to `v0.10.1`
- Update: Updated all packages to newest versions

## v0.9.1 | 5 Apr 2023

- `dbc-influxdb` version was updated to `v0.8.1`

## v0.9.0 | 9 Mar 2023

- `dbc-influxdb` version was updated to `v0.8.0`

## v0.8.1 | 2 Mar 2023

- The x newest files are now detected based on file modification time instead of filedate
  in (`filescanner.filescanner.FileScanner.run`).

## v0.8.0 | 2 Jan 2023

- Updated all dependencies to their newest (possible) version
- `dbc-influxdb` version was updated to `v0.7.0`

## v0.7 | 26 Nov 2022

- Added support for `-ALTERNATING-` filetypes (special format). For a description of this
  special format please see CHANGELOG of `dbc-influxdb` here:
    - [CHANGELOG dbc-influxdb](https://gitlab.ethz.ch/poet/dbc-influxdb/-/blob/main/CHANGELOG.md)
- `filescanner`: Changed the logic of how the filedate is parsed from the filename. Settings provided
  in filetype setting `filetype_dateparser` are now first converted to a list, then the script
  loops through the provided settings and tries to parse the filedate from the filename.
    - If one element in `filetype_dateparser` is `get_from_filepath`, then the parent subfolders
      from the filepath of the respective file are checked, e.g.:
        - Assuming the filepath for file `Davos-Logger.dat`
          is `//someserver/CH-DAV_Davos/10_meteo/2013/08/Davos-Logger.dat`, then the first
          subfolder is checked whether it matches a month (between `01` and `12`), and the
          second subfolder is checked whether it matches a year (between `1900` and `2099`).
          If both is True, then the filedate is constructed as datetime, in this case
          `dt.datetime(year=2013, month=8, day=1, hour=0, minute=0)`.
    - If one element in `filetype_dateparser` is `false`, then the filedate is constructed from
      the modification time of the respective file. Note that the modification time sometimes
      has nothing to do with the contents of the file.
- Included `nrows` setting for specifying how many data rows of each files are uploaded
  to the database. This is useful to quickly test upload data from many files, e.g., for
  checking if units of resolution changed. This setting was already available in `dbc-influxdb`,
  but now it can be passed directly from `dataflow`.

## v0.6.1 | 26 Oct 2022

- Updated dependency for `dbc-influxdb` to v0.5.0 (installed directly from GitLab)

## v0.6.0 | 29 Jul 2022

- Scripts for running `dataflow` on a local machine (on demand) are now collected in folder `local_run`

## v0.5.0 | 17 Jul 2022

- File data are now uploaded with timezone info `timezone='UTC+01:00`, which corresponds to
  CET (Central European winter time, UTC+01:00). This way all data are stored as `UTC` in the
  database. `UTC` is the same as `GMT`.
- Created Python file `local_run.py`. This file allows to upload files manually from a local machine.
  This is necessary to upload the historic data (many files). The script uses `multiprocessing` run
  in parallal. Parallelization currently works for FILEGROUPS.
- Implemented new arg `parse_var_pos_indices` for `dbc-influxdb.upload_filetype()`, which is now part
  of the `configs` for all filegroups:
    - `parse_var_pos_indices=filetypeconf['data_vars_parse_pos_indices']`

## v0.4.1 | 6 Jul 2022

- Added check: filesize must be > 0, otherwise file is skipped
- Added check for empty data before extending filescanner_df

## v0.4.0 | 28 Jun 2022

- The `dbc` package is now included with its new name `dbc-influxdb`

## v0.3.0 | 26 Jun 2022

- Moved `varscanner` to `dbc` package
- Now using `dbc` package (currently v0.1.0) to scan files for variables and to upload data to database
- `dbc` was installed directly from the release version on GitLab when `dataflow` is installed on the
  database server with `pipx`. During development, `dbc` is included as dev-dependency from a local folder.
- Removed `filereader` module, it is now part of the `dbc` library
- Removed `freqfrom` from tags (in `dbc`, but mentioning this here)
- Refactored code

## v0.2.1 | 18 Jun 2022

- `dataflow` is now part of project `POET`
- `configs` folder (with filegroups etc.) is no longer part of `dataflow`,
  but a separate project
- `dbconf.yaml`, the configuration for the database, is no longer in the
  `configs` subfolder, but in subfolder `configs_secret`

### Data Updates

Updated in `configs` folder:

- Added filetype `DAV12-RAW-FF4-TOA5-DAT-TBL1-1MIN-202006241033`
- Added filetype `DAV12-RAW-FF5-TOA5-DAT-TBL1-1MIN-202006240958`
- Added filetype `DAV12-RAW-FF3-TOA5-DAT-TBL1-1MIN-201903041642`

## v0.2.0 | 16 May 2022

- Target bucket is now determined from CLI args `site` and `datatype` instead
  of from `filetype` configuration.
- Therefore, the `db_bucket` setting in the `filetype` configuration files has
  been removed.
- It is now possible to directly upload data to the `test` bucket by setting the
  `testupload` arg to `True`. (not yet available in CLI)
- Removed the tag `srcfile`: this tag will no longer be uploaded to the database.
  The reason is that this tag causes duplicates (multiple entries per timestamp for
  the same variable) in case of overlapping source files.
- Since `srcfile` is no longer stored as tag, it is now output to the log file.
- Added new option in filetype settings: `data_remove_bad_rows` which has similar
  functionality as `data_keep_good_rows`, but it removes data rows based on e.g. a
  string instead of keeping them. This option was implemented because of inconsistencies
  in filetype `DAV17-RAW-NABEL-PRF-SSV-DAT-P2-5MIN-200001010000`.
- Started documentation of filetype settings in `configs`:`filegroups`:`README.md`
- Added a general filetype of EddyPro _fluxnet_ files (Level-0 fluxes)
- Restructured the `configs`:`filegroups`: the `processing` subfolder now contains
  filetypes that are the same across sites, e.g., the `filetype` for EddyPro
  full_output files.
- Added additional restriction for `20_ec_fluxes`:`Level-0` files: the path to
  their source file must contain the string `Level-0`.
- Added option to ignore files that contain certain strings.
- Added `filetype`s for early DAV17 NABEL CO2 profiles and DAV13 profile data

## v0.1.0 | 3 May 2022

- All configs except for the database settings are now part of the main code. The database  
  settings in the file `dbconf.yaml` remains external (outside main code) for security reasons.

## v0.0.8 | 2 May 2022

- The "filescanner-was-here" file is now generated in the folder as soon as `varscanner`
  is working in the respective folder (before file was generated after `varscanner` finished).
  This allows the parallel execution of the script because it avoids that two parallel
  `varscanner` runs interfere in the same folder.
- For each variable, a gain can now be specified in the filetype. If no gain is given, then
  gain is set to 1. If gain is set, then the raw data values are multiplied by gain before
  ingestion to the database.
- In the filetype configurations, the keys `filetype_id` and `filetype_dateparser` now
  accept lists where multiple values can be defined. This is useful if the file naming
  changed, but the data format remained the same, e.g. `DAV11-RAW` files.
- Added [wcmatch](https://facelessuser.github.io/wcmatch/) library for extended pattern matching
  (not used at the moment)
- In the filetype configurations, `filetype_dateparser` can now be given as part of the
  filename, e.g. in `DAV11-RAW`. The filename is now parsed for the filedate based on
  the length of the provided `filetype_dateparser` strings.

## v0.0.7.1 | 14 Feb 2022

- FIXED: Import error when using CLI

## v0.0.7 | 14 Feb 2022

- ADDED: List of ignored extensions, currently part of `filescanner`

## v0.0.6 | 28 Jan 2022

- ADDED: Support for EddyPro full output files
- ADDED: The variable name stored as `_field` is now also stored as tag `varname`
  to make it accessible via tag filters.
- CHANGED: Instead of the full filepath of the source file, the database now only
  stores the filename in tag `srcfile`. Main reason is that depending on from where
  the file is ingested, the full filepath can be different (e.g. if the raw data server
  is mounted differently on a machine), which then results in a different tag
  entry. In such case the variable is uploaded again (because tags are different),
  even though it is already present in the db.
- CHANGED: Auxiliary variable info are now collected in separate `measurement` containers
  `_SD` (standard deviations), `_RAW` (uncorrected) and `IU` (instrument units). This
  change did not affect the `dataflow` source code, but was done via the `configs`
  (which is a folder separate from the source code).

## v0.0.5 | 10 Jan 2022

- Added 'if testrun' option in main for testing the script locally

## v0.0.4 | 21 Dec 2021

- ADDED: `filescanner` now outputs an additional file that lists all files for which no filetypes were defined
- ADDED: `varscanner` now outputs an additional file that lists all variables that were not greenlit (i.e.
  not defined in the `configs`) and therefore also not uploaded to the db
- ADDED: new filetype `CHA10-RAW-TOA5-DAT-TBL1-1MIN-201612071258` (in external folder `configs`)
- ADDED: new filetype `FRU10-RAW-TOA5-DAT-TBL1-1MIN-201711201643` (in external folder `configs`)

## v0.0.3 | 20 Dec 2021

- ADDED: README now shows a list of currently implemented filetypes
- ADDED: new filetype `DAV12-RAW-FF6-TOA5-DAT-TBL1-1MIN-202110221616` (in external folder `configs`)
- ADDED: new filetype `DAV10-RAW-TOA5-DAT-TBL1-10S-201802281101.yaml` (in external folder `configs`)
- REMOVED: some `print` checks from code

## v0.0.2 | 19 Dec 2021

### Refactoring

- Changed: `filescanner` and `varscanner` can now be executed independently
    - `filescanner` scans the server for data files and outputs results to `dataflow` output folder
    - `varscanner` scans the `dataflow` output folder for **all** `filescanner` results
- Changed the way required subpackages are imported: included a `try-except` clause that first tries to
  import subpackages with relative imports (needed for CLI execution of the script on the server
  after `pipx` installation of the script), then, if the relative imports failed, absolute imports are  
  called (needed for script execution without `pipx` installation). In short, after the script was installed
  using `pipx` it needed relative imports, while absolute imports were needed when the script was directly
  executed e.g. from the environment.
- Removed: `html_pagebuilder` is no longer executed together with `filescanner` and `varsvanner`.  
  Instead, it will be in a separate script.

## v0.0.1 | 13 Dec 2021

### Initial Release

#### General

- First implementations of DataScanner, VarScanner and FileScanner
- First implementation of html_pagebuilder

**Check variable naming after all current files running**

# todo

data_version from settings file
time resolution in CLI?

- meteoscreening files > todo
  ?Overview of data uploaded to database.
  store var dtype in info

one hot encoding for strings in chambers?

auto-detect bucket
units for all files? prioritize units given in yaml
timezone for db?
timestamp END or START?
average of winddir
remove offset from radiation
mode
html
log output
tests