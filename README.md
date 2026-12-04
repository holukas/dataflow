# dataflow

`dataflow` is a CLI script running on the `gl-calcs` Linux server that hosts the
InfluxDB time series database. The script scans folders for files and tries
to assign a `filetype` to each found file. If a `filetype` was successfully
assigned to a specific file, `dataflow` uploads the data of the respective
file using the settings for the respectively assigned `filetype`.

`dataflow` scans folders for files and then, for each found file, it:

- reads found files
- scans found files for variables
- uploads found data to the database

The database functionality (reading, scanning and uploading) is built directly into `dataflow` via
the `influxdb-client` library; the previously required `dbc-influxdb` dependency is no longer used.

`dataflow` configurations, including the different `filetypes`, are given in the `configs` folder.

Configurations for accessing the database are not included in the `configs` folder for security reasons.

`dataflow` uses `uv` for dependency management and runs on Python 3.12.

## Currently defined filetypes

Filetypes are defined in the `configs`, see here: [Filetypes](https://github.com/holukas/configs/tree/main/filegroups)

## Development setup

`dataflow` uses [`uv`](https://docs.astral.sh/uv/) and Python 3.12.

```
uv sync          # create the virtual environment and install all dependencies
uv run dataflow -h   # run the CLI inside the managed environment
uv build         # build the source archive (.tar.gz) and wheel into ./dist
```

`uv` reads the pinned Python version (3.12) and the locked dependencies (`uv.lock`) automatically and
will download Python 3.12 if it is not already available.

## Installation on the database server gl-calcs using pipx

`gl-calcs` is a Linux computer running **Red Hat Enterprise Linux (RHEL) 8.9**. `dataflow` is
installed there as an isolated CLI tool with [`pipx`](https://pipx.pypa.io/).

> [!IMPORTANT]
> `dataflow` requires **Python 3.12**. RHEL 8.9 ships Python 3.6 as its default `python3`, so `pipx`
> must be pointed at a separately provided Python 3.12 interpreter (see step 1). If you install with
> the system Python, the install fails with an "unsupported Python version" / "requires-python" error.

### 1. Make a Python 3.12 interpreter available

On RHEL 8.9, install Python 3.12 from the AppStream repository (requires `sudo`):

```bash
sudo dnf install -y python3.12
which python3.12             # -> /usr/bin/python3.12
```

This is used as `<py312>` below. Installing `python3.12` does **not** change the system default
`python3`, so it is safe.

If `sudo` is not available, let `uv` provide a standalone Python 3.12 in user space instead (RHEL
8.9's glibc is new enough for uv's prebuilt CPython):

```bash
# install uv once (https://docs.astral.sh/uv/getting-started/installation/)
curl -LsSf https://astral.sh/uv/install.sh | sh

uv python install 3.12
uv python find 3.12          # -> e.g. /home/holukas/.local/share/uv/python/cpython-3.12.x/bin/python3.12
```

### 1b. Find the path to the Python 3.12 interpreter

`<py312>` in the `pipx install` command below is a **placeholder** — replace it with the full path to
the Python 3.12 executable you just installed. How to find that path:

If you installed via `dnf`, the executable is `python3.12` on the `PATH`. Get its full path with:

```bash
which python3.12
# -> /usr/bin/python3.12
```

If you installed via `uv`, ask uv directly:

```bash
uv python find 3.12
# -> /home/holukas/.local/share/uv/python/cpython-3.12.x/bin/python3.12
```

Verify the path you found really is Python 3.12 before using it (replace the path with your own):

```bash
/usr/bin/python3.12 --version
# -> Python 3.12.x
```

Use that exact path as `<py312>` in step 3. For example, if `which python3.12` returned
`/usr/bin/python3.12`, the install command becomes:

```bash
... pipx install --force --python /usr/bin/python3.12 ...
```

> [!TIP]
> If `which python3.12` prints nothing, the interpreter is not on your `PATH` — re-check step 1, or
> use the absolute path that `dnf`/`uv` installed it to.

### 2. Build the distribution and the constraints file

On the dev machine, build the source archive and export the exact library versions from `uv.lock`:

```bash
uv build                     # writes dataflow-<version>.tar.gz (+ .whl) into ./dist
uv export --frozen --no-hashes --no-emit-project --no-dev --format requirements-txt -o dist/constraints.txt
```

Copy both `dist/dataflow-<version>.tar.gz` and `dist/constraints.txt` to `gl-calcs`, e.g. to
`/home/holukas/source_code/dataflow/`.

> [!IMPORTANT]
> Always install with the constraints file. `pyproject.toml` only sets lower bounds
> (e.g. `pandas>=2.1.0`), so without the constraints pip installs the newest versions at install
> time, which can differ from the versions tested locally with `uv.lock` (e.g. pandas 2 vs. 3).
> The run log file lists the versions that were used (line `versions: ...`).

### 3. Install with pipx (pinned to Python 3.12)

On gl-calcs, `dataflow` is installed **globally**: environments in `/opt/pipx`, the `dataflow`
command in `/opt/pipx_bin` (on the `PATH` of the users and of `/etc/crontab`). `pipx` itself is in
`/usr/local/bin`, which is not on the `PATH` of `sudo`, so call it with its full path. Use
`--force` to replace an existing install:

```bash
sudo PIPX_HOME=/opt/pipx PIPX_BIN_DIR=/opt/pipx_bin /usr/local/bin/pipx install --force \
    --python <py312> \
    --pip-args="-c /home/holukas/source_code/dataflow/constraints.txt" \
    /home/holukas/source_code/dataflow/dataflow-<version>.tar.gz
```

- Without `--python <py312>`, pipx uses its own Python (3.9) and fails with "requires a different
  Python".
- Without `PIPX_HOME`/`PIPX_BIN_DIR`, pipx installs a separate copy for the current user only, and the
  cronjobs keep using the old version.
- The warning "'/opt/pipx_bin' is not on your PATH" refers to root's PATH under `sudo` and can be
  ignored.

Verify the install and the library versions:

```bash
dataflow -h
sudo PIPX_HOME=/opt/pipx PIPX_BIN_DIR=/opt/pipx_bin /usr/local/bin/pipx runpip dataflow list
```

The versions of `pandas`, `numpy` and `influxdb-client` must match `constraints.txt`.

### 4. Uninstall

```bash
sudo PIPX_HOME=/opt/pipx PIPX_BIN_DIR=/opt/pipx_bin /usr/local/bin/pipx uninstall dataflow
```

> [!TIP]
> Since the project already uses `uv`, you can skip `pipx` entirely and manage the tool with
> `uv tool install --python 3.12 --constraints constraints.txt /path/to/dataflow-<version>.tar.gz`
> (and `uv tool uninstall`). This installs the same isolated `dataflow` command without needing
> `pipx`.

## Starting the script using the CLI

### Overview of CLI arguments

Accessed using the help argument with `python .\main.py -h`.

```
usage: main.py [-h] [-y YEAR] [-m MONTH] [-l FILELIMIT] [-n NEWESTFILES] site datatype access filegroup dirconf                                                      
                                                                                                                                                                     
dataflow                                                                                                                                                             
                                                                                                                                                                     
positional arguments:                                                                                                                                                
  site                  Site abbreviation, e.g. ch-dav, ch-lae                                                                                                       
  datatype              Data type: 'raw' for raw data, 'processed' for processed data                                                                                     
  access                Access to data via 'server' address (e.g. outside gl-calcs) or 'mount' path (e.g. on gl-calcs)                                               
  filegroup             Data group, e.g. '10_meteo'                                                                                                                  
  dirconf               Path to folder with configuration settings                                                                                                   
                                                                                                                                                                     
optional arguments:                                                                                                                                                  
  -h, --help            show this help message and exit                                                                                                              
  -y YEAR, --year YEAR  Year (default: None)                                                                                                                         
  -m MONTH, --month MONTH                                                                                                                                            
                        Month (default: None)                                                                                                                        
  -l FILELIMIT, --filelimit FILELIMIT                                                                                                                                
                        File limit, 0 corresponds to no limit. (default: 0)                                                                                          
  -n NEWESTFILES, --newestfiles NEWESTFILES                                                                                                                          
                        Consider newest files only, 0 means keep all files, e.g. 3 means keep 3 newest files. Is applied after FILELIMIT was considered. (default: 0)
  --dry-run             Scan and read all files and write all reports (e.g. 3-2_*_units_missing.csv), but write nothing to the
                        database. Does not connect to the database and does not need the database settings (dbconf.yaml).
  --test-upload         Upload to the test bucket 'a' instead of the bucket of the site (<site>_<datatype>).
  --batch-size BATCH_SIZE
                        Points per write request to the database (uploads only). (default: 50000)
```

### Test a run without uploading (`--dry-run`)

`--dry-run` runs everything except the upload: files are scanned, read and checked, and all reports
are written to the run folder. It does not connect to the database. Use it e.g. after installing a
new version on gl-calcs, with the same arguments as the cronjob:

```bash
dataflow ch-ls2 processed mount 20_ec_fluxes /home/holukas/source_code/configs -y 2026 --dry-run
```

`--test-upload` uploads to the test bucket `a` instead of the real bucket.

### Example for starting the script on a Linux computer

With the `dataflow` script installed via `pipx` (see above) it can be called with

`dataflow ch-aws raw mount 10_meteo /home/holukas/source_code/configs -y 2023 -n 10`

- `dataflow` uses the script installed with `pipx`
- `ch-aws` is the site
- `raw` is the datatype, in this case we want to upload raw data
- `mount` means we are using the mounted server locations defined in the `configs`
- `10_meteo` is the filegroup, basically this is the subfolder we use to store this kind of data on the raw data
  server.
- `/home/holukas/source_code/configs` is the location of the config files, in this case we are using
  the location on the Linux computer.
- `-y 2023` means that only data for the year 2023 are considered (i.e., searched and uploaded to the database)
- `-n 10` means that of all files found, only the newest 10 files are considered

This command can easily be used to automate execution e.g. via `cronjobs`.

Alternatively the script can be called directly from the source code via the `uv`-managed environment:

`uv run python .\main.py ch-aws raw mount 10_meteo /home/holukas/source_code/configs -y 2023 -n 10`


### Example for starting the script locally on a Windows computer

This example executes the script on a Windows computer using the CLI.

`uv run python .\main.py ch-aws raw server 10_meteo "F:\Sync\luhk_work\20 - CODING\22 - POET\configs" -y 2023 -n 1`

- `uv run python` runs Python 3.12 inside the `uv`-managed environment for this project
- `main.py` is the entry point for the script
- `ch-aws` is the site
- `raw` is the datatype, in this case we want to upload raw data
- `server` means we are using the network addresses such as `\\serverxyz.ethz.ch\archive\FluxData`
- `10_meteo` is the filegroup, basically this is the subfolder we use to store this kind of data on the raw data
  server.
- `"F:\Sync\luhk_work\20 - CODING\22 - POET\configs"` is the location of the config files, in this case we are using
  a local Windows folder.
- `-y 2023` means that only data for the year 2023 are considered (i.e., searched and uploaded to the database)
- `-n 10` means that of all files found, only the newest 10 files are considered

## Exit codes

The `dataflow` CLI ends with an exit code that cron and scripts can check:

| Code | Meaning |
|---|---|
| `0` | All files were processed (skipped files, e.g. 0 bytes, are not errors) |
| `1` | The run could not start (missing config or source folder, problems in the filetype configs, site not in `dirs.yaml`, Windows path on Linux) or crashed |
| `2` | The run finished, but files failed (report `4-0_*_failed_files.csv`), database writes failed, or points are missing in the database (report `4-1_*_db_check.csv`) |

After an upload, `dataflow` counts the points of every series it wrote in the database (from the first
to the last timestamp of the run) and compares them with the points it sent. Report
`4-1_*_db_check.csv` lists each series with `points_sent`, `points_in_db` and `missing`; the summary
says `database check: all ... points of ... series found` or how many are missing. The database
may hold more points than were sent (older uploads of the same series in that range), not fewer.

## Checking new files and variables before uploading (scan script)

`dataflow.local_run.scan_files_vars` checks what is defined in the configs and what not, without
writing to the database. Run it from the repo root, with network access to the data:

1. **Files and filetypes** (fast, reads no file): which files have no filetype config yet.

   ```
   uv run python -m dataflow.local_run.scan_files_vars ch-aws raw --all-filegroups -y 2020- -p 6 --files-only
   ```

2. **Variables**, after new filetypes are in the configs (or together with step 1, without
   `--files-only`): which columns of the files are not in `data_vars` (not whitelisted, not
   uploaded) and which units are not in `units.yaml`.

   ```
   uv run python -m dataflow.local_run.scan_files_vars ch-aws raw --all-filegroups -y 2020- -p 6
   ```

| Argument | Meaning |
|---|---|
| `ch-aws` / `all` | Site, or all sites in `filegroups/raw` of the configs (raw only) |
| `raw` / `processed` | Datatype |
| `10_meteo ...` / `--all-filegroups` | Filegroups, or all filegroups of the site in the configs |
| `-y` | Years: `2026`, `2018 2020`, `2015-2026`, `2020-` (every year folder from 2020 on), `all`. One job per filegroup and year. Without `-y` the whole filegroup folder is one job |
| `-m` | Month (with one year) |
| `-p` | Jobs at the same time, 4 to 8 is useful (the network share is the limit) |
| `--files-only` | Only scan for files and filetypes, read no file |
| `--nrows` | Data rows read (and uploaded) per file: default 50 for dry runs, all for uploads, `0` = all. `--test-upload --nrows 50` uploads only the first 50 rows of each file (quick test). Not with `--upload --replace` |
| `--dirconf` | Configs folder (default `F:\dev\poet\configs`) |
| `--upload` | Upload to the bucket of the site (`<site>_<datatype>`), all rows, time resolution detected (the same as a normal run) |
| `--test-upload` | Upload to the test bucket `a` |
| `--replace` | With `--upload`/`--test-upload`: before uploading, delete per filegroup (tags `site` and `filegroup`) the whole range of the call: all data without `-y` or with `-y all`, everything from 2020 on with `-y 2020-`, else the given years or month (UTC) |
| `--yes` | Upload without asking (otherwise the script asks for `yes`) |
| `--batch-size` | Uploads: points per write request to the database (default 50000), e.g. to compare upload times |

To scan another site, change the first argument (`ch-dav`, `ch-cha`, `ch-lae`, ...). `all` runs
every site in one call: the call folder is then `runs/all/<datatype>/...` and the job folders are
`<site>_<filegroup>_<year>`. Site by site keeps the pages readable and lets you fix the configs of
one site before the next.

What the scan covers: only sites with a folder in `filegroups/raw` of the configs (and in
`dirs.yaml`), and only filegroups with a configs folder. Server folders without one are not
scanned, so their files do not show up as "without filetype". Sites in `dirs.yaml` without a
configs folder (e.g. `ch-das`, `ch-las`, `ch-ls2`, the `_ino` sites) are left out of `all`.

Uploads first check the database (connection, bucket, retention), then, with `--replace`,
delete and only then read and upload files. `-p` runs upload jobs in parallel as well (each job
has its own connection; 2 to 4 keeps the load on the database moderate). Example, test bucket first:

```
uv run python -m dataflow.local_run.scan_files_vars ch-aws raw 10_meteo -y 2026 -p 4 --test-upload --replace --nrows 50
uv run python -m dataflow.local_run.scan_files_vars ch-aws raw --all-filegroups -y 2020- -p 2 --upload --replace
```

`--replace` makes a re-upload repeatable: afterwards the bucket holds exactly what the current
configs produce for this range (no old series with other tags, e.g. old units), also for years
without a folder. It refuses filegroups whose filetypes write another `filegroup` tag. If the
upload fails after the delete, the range has a gap until the call is run again.

To see what is in the database (read only, Flux): series, points, first and last time per
site and filegroup tag, e.g. `uv run python -m dataflow.local_run.check_db ch-aws --bucket a -y 2026 -m 3`
(`-y` also `2020-` or `all`). In a site bucket it shows all data, also with another or no site or
filegroup tag, and says whether a `--replace` deletes it. A second table lists the series per
`config_filetype` tag and whether that filetype is still in the configs (if not: left from an
older upload). `--write-marker <filegroups>` (bucket `a` only) writes one marker point per
filegroup, which an upload with `--replace` of that range must delete.

Testing `--replace` (one month, test bucket):

1. `scan_files_vars ch-aws raw --all-filegroups -y 2026 -m 3 -p 4 --test-upload --replace`
2. `check_db ch-aws --bucket a -y 2026 -m 3`, then the same with `--write-marker <filegroups>`
   (marker `present`)
3. The upload of step 1 again
4. `check_db ch-aws --bucket a -y 2026 -m 3`: marker `gone`, series, points, first and last time
   as in step 2, report `0-3` of the second call lists the deletes as `deleted`

The marker is in no file, so only the delete can remove it. `check_db` counts fewer points than
the upload wrote: the first hour of local-time files (e.g. 1 March 00:00 CET = 28 February 23:00
UTC) is outside the UTC month. It is not deleted, the upload overwrites it.

Output, one folder per call (`out_dataflow` from `dirs.yaml`):

```
<out_dataflow>/runs/<site>/<datatype>/DF-<date-time>_<years>_<mode>/   mode: files-only, dry-run, (test-)upload[-replace]
    0-1_*_report.html     start here: one page for all jobs (navigation, filter, copy buttons)
    0-0, 0-2, 1-0 ... 3-2 the reports of all jobs combined (1-1, 1-2, 3-1, 3-2 added up over years)
    <filegroup>_<year>/   one job: its log, reports and page
```

On the page: 'Files without filetype' (name patterns, to write a `filetype_id`), 'Filetypes of
the config', 'Variables not in the config' (with 'Copy as data_vars draft'), 'Variables: config and
files' and 'Units not in units.yaml'. `data_vars` is a whitelist, so variables of the config that
are missing in some files are information, not errors. The time resolution of the files is not
detected in a scan (faster). To rebuild the page of an existing job folder:
`uv run python -m dataflow.local_run.report_html <job folder>`.

## Checking units before uploading (scan run)

A unit that is not a key in `units.yaml` is uploaded with `units=-not-defined-` (on purpose: the
data is uploaded also before `units.yaml` is complete). When the unit is added to `units.yaml`
later, a new upload creates a second series next to the `-not-defined-` one, so upload that
filegroup again with `--replace`, which deletes the old data first.
To find such units before uploading:

1. Run a scan without upload for the sites and filegroups to check: the CLI with `--dry-run`
   (e.g. on gl-calcs, where all data is mounted), or `local_run.py` with `INGEST = False`. Each run writes `3-2_*_units_missing.csv` (one row per unit) if units are missing,
   and `3-1_*_varscanner_vars_coverage.csv` (column `units_missing`, one row per variable).
2. Combine all runs and check the configs:

   ```
   uv run python -m dataflow.local_run.units_report --dirconf F:\dev\poet\configs
   ```

   This reads all `3-1_*` reports below the runs folder (`out_dataflow` from `dirs.yaml` + `runs`,
   or `--runs <folder>`), checks the `units:` of all filetype configs against `units.yaml` (without
   reading data files), prints the units with the most variables first and writes four CSV files
   (`units_missing_scanned_per_unit/per_var.csv`, `units_missing_configs_per_unit/per_var.csv`) to
   `<runs>/units_report_<date-time>` (or `--out <folder>`).

The column `source` says where to fix a unit: `config` = `units:` in the filetype YAML (fix it there
or add the unit to `units.yaml`), `file header` = the unit comes from the data file (add it to
`units.yaml`).