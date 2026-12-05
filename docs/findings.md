# Findings for the documentation

Notes collected while checking dataflow and the filetype configs, to be turned into user docs
later. Newest first within each section. Each note says where it was found and when.

## Method: checking a filetype config against its files (2026-12-05)

How `AWS10-RAW-201512091404-CSV-1MIN` (CH-AWS) was checked and corrected. Everything up to the
edit is read only. Priority: raw filetypes valid from 2020 on.

**1. Find the files.** Source folder = `dirs.yaml` `raw_server` + site folder + filegroup, e.g.
`\\hest.nas.ethz.ch\green_groups_gl_rawdata\FluxData\CH-AWS_CrapAlv\10_meteo\<YEAR>\<MM>`. Keep
only files that match `filetype_id` and whose filedate is within `filetype_valid_from`/`_to`
(here 1586 files). In Python on Windows, write the UNC path with forward slashes
(`//hest.nas.ethz.ch/...`), `glob` does not find it with backslashes.

**2. Headers of all files** (first line only, fast): how many header variants, from which file
on; does the file have a units row (TOA5: yes, these CSV files: no)? Compare the columns with
`data_vars`: config variables never in the files, file columns not in the config, and names that
differ only by case (`RECORD` in the config, `Record` in the files: never matched).

**3. Read the data with dataflow's own reader**, one complete file per month (here 27 files,
28,298 rows): `get_conf_filetypes(folder)` for the config, then
`FileTypeReader(filepath, filetype, filetypeconf, nrows=None)`, `get_data()` and
`get_read_stats()`. `timestamp_invalid` > 0 means the timestamp format does not fit (here: all
rows, because the files write `.0` seconds). Also look at the raw text of a few lines (`head`).

**4. Values against units**, per column: min, 1 %, median, 99 %, max and the number of values.
Plausible ranges used:

| Quantity | Unit | Plausible range |
|---|---|---|
| air, soil, sensor temperature | degC | about -40 to 50 |
| relative humidity | % | 0 to about 102 |
| SW_IN / SW_OUT | W m-2 | about -30 (night offset) to 1400 |
| LW_IN / LW_OUT | W m-2 | about 150 to 500 |
| LW_*_RAW (net thermopile) | W m-2 | about -200 to 50; in mV about 100 times smaller |
| PPFD | umol m-2 s-1 | 0 to about 2500, about 2 times SW_IN |
| soil heat flux G | W m-2 | about -100 to 200 |
| SWC as fraction / in % | - / % | 0 to 0.6 / 0 to 60 (fraction needs `gain: 100` for %) |
| soil water potential WP | kPa | about -1500 to 0 |
| logger supply / internal battery | V | about 11-14 / about 3.0-3.6 |

**5. Cross-checks between variables** where possible: `sigma*(T_RAD+273.15)^4 + LW_RAW = LW`
(here within 0.14 W m-2, so `LW_RAW` is in W m-2), `PPFD_IN / SW_IN` about 2 in daylight.

**6. Fill values**: values far outside any range that repeat exactly (here `-2.147484e+09` =
int32 minimum in `DNTP`), check how they are written in the file text and add that text to
`data_na_values`.

**7. Config text**: units without quotes (search `units: ` not followed by a quote) and
`units: false`.

**8. Edit** (configs repo): keep the line endings of the file (CRLF/LF); comment the reason in the
config where it is not obvious (e.g. LW_RAW in W m-2, the timestamp example); change only what
the checks showed.

**9. Test after the edit**: (a) all configs of the folder still load (`get_conf_filetypes`, the
config check); (b) the reader on one file per month again: `timestamp_invalid` 0, fill value gone;
(c) a dry run through the CLI on a few real files, e.g.
`uv run dataflow ch-aws raw server 10_meteo F:\dev\poet\configs -y 2016 -m 7 -l 3 --dry-run`, and
in the reports: `3-0` (field, units, number of values per variable), `3-2` (units missing in
`units.yaml`, should be empty); delete the test run folders afterwards.

**10. Document**: one line per change in the configs `CHANGELOG.md` (unreleased section), the
finding here, and a `CHECKED <date>` block in the filetype's header comments (after `# First
file` / `# Last file`, before the settings) with how it was checked (which files, which tests),
the result and what is still open. Example: `AWS10-RAW-TBL1-201701260236-TOA5-DAT-1MIN`.

Changing a unit, a raw name or the timestamp changes the uploaded series (tags) or adds data, so
these fixes take effect with the planned full re-upload with `--replace`.

## Measurements and sensors

### Longwave radiation: `LW_*_RAW` is a net signal, negative is normal (2026-12-05)

- A pyrgeometer (CNR1/CNR4) thermopile measures the **net** longwave exchange between sky (or
  ground) and the sensor body: `LW_IN_RAW = LW_IN - sigma * T_RAD^4`. The sensor is usually
  warmer than the sky, so `LW_IN_RAW` is negative (CH-AWS 2015-2018: -145 to +1, median -71).
- The longwave radiation is `LW = sigma * (T_RAD + 273.15)^4 + LW_RAW` with
  `sigma = 5.67037e-8` (dataflow rawfunc `calc_lw`, `calc_lwin` in `rawfuncs/common.py`), always
  positive (CH-AWS: 181 to 416 W m-2).
- **Unit of `LW_*_RAW`:** loggers that already apply the sensor sensitivity write it in
  **W m-2**; only the plain thermopile voltage is in mV (about 100 times smaller, around +-1 mV).
  Test per file: if `sigma * T_RAD^4 + LW_RAW` equals the logged `LW` (CH-AWS: within 0.14 W m-2
  median), `LW_RAW` is in W m-2.
- Found wrong: `AWS10-RAW-201512091404-CSV-1MIN` (CH-AWS 10_meteo) labelled `LW_IN_RAW_*`,
  `LW_OUT_RAW_*` as `mV`, the values are W m-2 (fixed in the configs 2026-12-05). Also in
  `AWS10-RAW-TBL1-201701260236-TOA5-DAT-1MIN` (CH-AWS, 2017 to today): the config says `mV`, the
  units row of every TOA5 file says `W m-2` (found 2026-12-05). The configs
  commit `e7d8402` (2024-12-24, "mV units for RAW and IU variables in LW measurement") set `mV` for
  these variables, so other filetypes may have the same problem: check them with the test above.

### PPFD and SW_IN (2026-12-05)

- Plausibility check: `PPFD_IN / SW_IN` is about 2 (umol m-2 s-1 per W m-2) in daylight
  (CH-AWS 2015-2018: median 1.90, 5-95 % 1.82-2.40).
- `umol m-2 s-2` in configs and file headers is a typo for `umol m-2 s-1` (CH-AWS, fixed in the
  configs 2026-12-04). **All** CH-AWS TBL1 TOA5 files (2017 to today) write `umol m-2 s-2` in the
  units row for every PPFD column; with `units: false` these were uploaded as `-not-defined-`
  (found 2026-12-05 in `AWS10-RAW-TBL1-201701260236-TOA5-DAT-1MIN`).

### Other CH-AWS observations (AWS10-RAW-201512091404-CSV-1MIN, 2026-12-05)

- `BV_CR1000_BOX` is about 3.4 V: the CR1000 internal lithium battery, not the supply (`SV`, about
  12 V).
- `SWC_GF2_*` is logged as a fraction (0.05-0.42), the config converts it with `gain: 100` to %.
- `SW_IN`/`SW_OUT` have a night offset of about -20 W m-2 (thermal offset), not a unit problem.
- **The timestamps could not be read at all**: the files write `2016-07-01 18:50:00.0` (with a
  fraction of a second), the config format was `%Y-%m-%d %H:%M:%S`, so every row had an invalid
  timestamp and none of the 1586 files (Dec 2015 to Feb 2018) was read or uploaded by the current
  dataflow. Fixed 2026-12-05 with `%Y-%m-%d %H:%M:%S.%f`. Whether older dataflow versions uploaded
  these files is not checked (look in the database for CH-AWS 1-min data 2015-12 to 2018-02).
  Other filetypes may have the same problem: scan reports show it as `read_timestamp_invalid`
  (report `2-0`) and as a console warning.
- `DNTP_CR1000_BOX` contains the fill value `-2.147484e+09` (int32 minimum, no NTP sync) in about
  6 % of the values; it was uploaded as data. Now in `data_na_values` (2026-12-05).
- The files have no units row (one header line), so units can only come from the config.
- The config listed `RECORD`, the files have `Record`: names are case-sensitive, so the record
  number was never uploaded (fixed 2026-12-05).
- Two header variants: from 2016-05-24 an extra column `OSO_CR1000_BOX_0_1_Max`.

### CH-AWS TBL1 TOA5 files (AWS10-RAW-TBL1-201701260236-TOA5-DAT-1MIN, 2026-12-05)

Checked: units rows of all 148 monthly files (2017-01 to 2026-12), values of 50 files from 2020 on
(1.8 million rows, read with dataflow's reader: no invalid timestamps, no skipped lines).

- The units row never changes within a column. 71 config entries are `units: false`; 63 of them
  map correctly from the header via `units.yaml`, the 8 PPFD ones do not (header `umol m-2 s-2`,
  see PPFD above).
- `LW_*_RAW`: config `mV`, header and values `W m-2` (LW test within 0.13 W m-2).
- `PPFD_IN / SW_IN` = 1.98 for all three sensors: PPFD is in umol m-2 s-1.
- **`SDP_GF2_0x05_1_Avg` changes from about 20 to about 2800 with the logger program of
  2025-05-20** (same column name, header still `unitless`); `SDP_GF2_0x15_1_Avg` (new in that
  program) is about 2800 from the start. Values of about 2800 are not a permittivity (1-80); the
  column probably holds another quantity (raw sensor output) since then. Open: what it is.
- `SWC_GF2_0x05_1_Avg` / `_0x15_1_Avg` are fractions (0-0.75) although the header says `% vol`;
  `gain: 100` makes them %. The new sensors from 2025-10 (`SWC_GF2_0x05_2`, `_0x10_1` ... `_0x50_1`)
  are already in % (no gain), with single spikes up to 4363.
- `SEC_GF2_0x10_1` and `_0x50_1` each contain the value `9999999` once (2026-08/09), a fill value
  that is uploaded as data.
- Fixed in the configs 2026-12-05: PPFD `umol m-2 s-1`, `LW_*_RAW` `W m-2`, the other 63
  `units: false` replaced by the exact header unit (e.g. `"msec"`, `"RN"`: the uploaded `units` and
  `raw_units` tags stay the same, checked with a dry run old vs new config), `9999999` in
  `data_na_values`. Not changed: `SDP` (open question above).
- Data quality, not units: `RH_M1B1` up to 126 % (2020-2022), single spikes in `TA`, `PPFD`, `TS`.
- `CH-AWS_iDL_BOX1_0_1_TBL1_20180404-1518.dat` starts with garbled bytes before `"TOA5"`, so its
  header is shifted by one line (before 2020, low priority).

### CH-AWS other raw meteo filetypes (2026-12-05, checked by agents, fixed the same day)

Fixed in the configs (decisions of the user): AWS11 wind speed one series (`WS_M3_3.5_1`), new soil
temperature sensor `TS_GF1_0.1_3`, `PTemp_C` as `T_LOGGER_BOX4_0_1`, `*_GF1_0x10_3` not uploaded
(commented out with the reason); AWS12 `99999` out of `data_na_values`, PREC interference left for
data screening; AWS13 set to `-IGNORE` (EC pressure, like CH-FRU); AWS15 `-999` missing value, `m`
and `dimensionless` units, `TA_M1_1.8_1` and `TA_M1_2.5_1` stay two series (user decision). All
`units: false` in AWS11/AWS12 replaced by the exact header units. Each filetype has a `CHECKED`
block in its header. Checked with dry runs old vs new config on real files: only the intended
fields, units and value counts changed.


**AWS11-RAW-TBL1-201909190000-TOA5-DAT-30MIN** (11_meteo_valley, 95 monthly files 2019-09 to
2026-12, all read): units all correct (33 `units: false` map to defined units, 30 given units match
the header). Naming problems:
- `WindSpeed_Avg` (field `WS_M3_X_1`) and `WS_M3_3x5_1_Avg` (field `WS_M3_3.5_1`) are the same
  sensor (both equal `WS_ms_S_WVT`): one sensor, two series.
- `TS_GF1_0x10_1` (SDI-12, from 2025-11-19) writes field `TS_GF1_0.1_1`, the same field as
  `TS_GF1_0x1_1_Avg`/`SoilTemp_Avg` at the same time with other values (collision).
- `*_GF1_0x10_3` fields are not in position format (`0x10` instead of `0.1`); they hold only 10
  zeros, same sensor as `0x10_1` (renamed 2025-11-19).
- `PTemp_C` (logger panel temperature) has `measurement: XXX`.
- Open: `LeafWet` only 0-10 (index or %?); SWC at 20-50 cm 47-92 % vol (above the Topp curve);
  `SWC_GF1_0x05_1` mostly 0 (soil contact?); restart zeros of the SDI-12 sensors (2025-10/11); the
  first file also holds data from 2017-06 (read and uploaded, the valid range only checks the
  filedate).

**AWS12-RAW-TBL1-201909231530-TOA5-DAT-10MIN** (12_meteo_rainfall, 89 monthly files): units
correct; `PREC_M2_3_1_Tot` is mm per 10 min (tips of 0.1 mm, not cumulative, yearly sums
900-1400 mm).
- Interference values uploaded as rain: 2020-08-29 04:40-14:00 (57 values, 954 to 3000.6 mm per
  10 min; 3000 mm = 50 tips per second, maybe mains noise) and 2019-10-16 01:20-13:10 (37 values).
  Not possible with `data_na_values` (values differ); `ignore_between` takes one range per variable.
- `99999` in `data_na_values` removes 2 real `RECORD` numbers (minor).
- `BV_iDL_BOX3_0_1` is always -1 (status flag, unit `flag`), its `_Std` always 0.
- Logger clock jumps back around midnight from 2023-11 on (about 30 times): duplicate timestamps,
  dataflow keeps the last row, about 6 rows lost each time.

**AWS13-RAW-202001010100-CSV-1MIN** (13_meteo_pressure, 6754 files 2020-01-01 to 2024-08-04, then
no more files): reading works (timestamp format fits).
- `PA_T1_1.3_1_1` is hPa (777-818, CH-AWS about 800 hPa), config `units: hPa` correct but not in
  quotes. 18 values `0` (uploaded as 0 hPa) and one `70.63`.
- `N_PA_T1_1.3_1_1` (number of samples per minute, mostly 1200): `units: false`, the CSV has no
  units row, so it is uploaded as `-not-given-`.
- 4 empty files (0 rows); 2 duplicate timestamps between two files (2020-05-04 13:00).
- The config header says "TOA5" and "Last file: currently running", but these are CSV files and the
  last one is from 2024-08-04. The pressure comes from the LI-7500 of the EC system, like the CH-FRU
  pressure files that were set to `-IGNORE` (available from the EC files).

**AWS15-RAW-201911130000-TOA5-DAT-1MIN** (15_meteo_snowheight, 2573 daily files 2019-11 to
2026-12): reading works.
- Snow depth (`D_SNOW_*`) has the fill value `-999` (written `-9.990e+02`, always with QUALITY 0,
  about 3 %, whole days in summer), not in `data_na_values`, uploaded as data.
- The config skips the units row (correct: newer files write `SMP` there), so all `units: false`
  are uploaded as `-not-given-`. `D_SNOW_*` and `DIST_1..3` are in m (header of 2022-2025 and
  values: winter 0.25-0.98 m); `QUALITY_SR50AT`, `DIAG_SR50AT`, `ERROR_1..3` are codes.
- `TA_M1_1.8_1` writes field `TA_M1_1.8_1`, `TA_M3_2.5_1`/`TA_M1_2.5_1` write `TA_M1_2.5_1`; the
  values are continuous at the rename (2020-11-12/13), the config header calls it a header
  correction: probably one sensor, two series.
- 3 units without quotes (`degC`).
- Open: what `DIST_1..3` measure (do not follow the snow depth; 0 when `ERROR` is 15/16); snow
  depth spikes of about 2 m with high QUALITY values (QC, not config).

### EddyPro COS fluxes at CH-LS2 (2026-12)

- COS is processed in the N2O slot of EddyPro (`col_n2o`, input in ppb). The absolute limit
  `al_n2o_min = 0.032` (ppm) in the EddyPro settings removes all COS values (COS is about 0.5 ppb),
  so the COS fluxes are empty. Fix in the EddyPro template (limits, `gas_mw`/`gas_diff`), not in
  dataflow.

## Units

### Units not in `units.yaml` (issue #14, decided 2026-12-04)

- A unit that is not a key in `units.yaml` is uploaded with `units=-not-defined-` (on purpose:
  the data must be in the database also before `units.yaml` is complete).
- Adding the unit later creates a second series on the next upload (the `units` tag changes), so
  the old one must be deleted: the planned full re-upload with `--replace` does this.
- Added 2026-12-04: `boolean`, `m2 s-2` (TKE, turbulent kinetic energy per mass), `pH`,
  `ph -> pH`.
- Units with the value `XXX` in date/time columns (`YEAR`, `DOY`, `TIME`, ...) do not matter:
  these columns are removed before the upload.
- Still open: `CO2`/`H2O` in CH-DAV `40_chambers_ghg` have `XXX`.

### Planned units check of all filetypes (2026-12-05, not done yet)

- Replace `units: false` with the unit from the file header (only files with a units row, e.g.
  TOA5).
- Compare config units with the header units; where there is no header unit, check value ranges
  (and the LW and PPFD tests above).
- All units in the filetype configs in quotes (`AWS10-RAW-201512091404-CSV-1MIN` done 2026-12-05,
  37 units).
- In the same check: timestamps that cannot be read (`read_timestamp_invalid`), raw column names
  that differ from the files only by case (e.g. `RECORD`/`Record`), and fill values that are
  uploaded as data (e.g. `-2.147484e+09`).

## Configs and uploads

### Switching off a filetype (issue #48, 2026-12-04)

- Only the suffix `-IGNORE` in the filetype name switches a filetype off: its files are found and
  listed in the scan reports, but not read or uploaded.
- `can_be_used_by_filescanner` was removed (no effect since 2023); the config check reports it as
  unknown.
- Which filegroups are uploaded automatically is decided by the cron jobs on gl-calcs, not by the
  configs. Processed data: only `20_ec_fluxes` EddyPro Level-0 (daily); all other processed
  filegroups (e.g. `10_meteo` with the METEOSCREENINGTOOL files) are uploaded on demand from a
  local machine.
- CH-FRU `13_meteo_pressure`: both filetypes are `-IGNORE`. 2005-2018 files hold the IRGA AGC
  signal (values 43.75/93.75), not pressure; from 2018-12-12 the files hold pressure from the eddy
  covariance system, which is available from the EC files.

### Time convention: everything in UTC+1 (CET, never summer time) (2026-12-05)

- All meteo and flux data files have their timestamps in CET winter time (UTC+1), also in summer.
  dataflow uses the fixed offset of each filetype config (`data_timestamp_timezone_offset_to_utc_hours: 1`),
  no time zone database.
- File modification times (`filemtime` in reports `1-*`, and the filedate of filetypes with
  `filetype_dateparser: false`, e.g. EddyPro Level-0 and METEOSCREENINGTOOL) are also in fixed
  UTC+1 (dataflow `MTIME_TZ`), so all times in dataflow follow the same convention, on Windows and
  on gl-calcs. In summer they are one hour earlier than the clock of a computer in Swiss time.

### Output folder on gl-calcs (issue #37, 2026-12-05)

- `out_dataflow_mount` in `dirs.yaml` is `/home/holukas/dataflow_out` (was the outdated
  `/home/holukas/source_code/test_out`). All runs with `access=mount` (the cron jobs) write their
  reports and logs to `/home/holukas/dataflow_out/runs/<site>/<datatype>/<filegroup>/<run_id>/`.
- The folder must exist and be writable for the user of the cron jobs; dataflow does not delete
  old run folders (a few MB per run).

### Order of updates on gl-calcs (2026-12-04)

- Copy the configs before installing a new dataflow: the config check of the new dataflow
  refuses settings that were removed (e.g. `can_be_used_by_filescanner`), and the cron jobs would
  stop with exit code 1. An older dataflow works with newer configs.
