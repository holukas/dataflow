"""HTML page of one dataflow run: all reports and the log on one page

One self-contained file in the run folder, 0-1_<run id>_report.html (all CSS and JS inline,
no internet needed). Navigation on the left, a search and sort for each table, and a copy
button for each output: tables are copied as tab-separated text (pastes into Excel as
columns), single values with the button next to them. The variables not in the config (3-1) can also be copied as a
draft of 'data_vars' entries.

Written by local_run/scan_files_vars.py after each job. To build it for existing run folders:
    uv run python -m dataflow.local_run.report_html <run folder> [<run folder> ...]
"""
import argparse
import csv
import json
import re
import sys
from pathlib import Path

_LOG_LINE = re.compile(r'^\d{4}-\d\d-\d\d (\d\d:\d\d:\d\d),\d+ (DEBUG|INFO|WARNING|ERROR|CRITICAL)\s?(.*)$')

# Reports in the order of the page. group 'check': what needs a look (navigation shows a
# warning when there are rows), 'details': everything else. needs_read: only written when
# files are read (not with --files-only / scan_only). problem: (column, values that are fine
# [, note columns ...]): a row needs a look if its value is not one of them or a note is not empty.
SECTIONS = [
    dict(prefix='0-2', id='jobs', group='check', title='Jobs of the scan', needs_read=False, optional=True,
         text="One dataflow run per filegroup and year. 'report' opens the page of the job, with its log "
              "and all its reports (also 'All variables, per file').",
         copy=['run_folder', 'error'], empty="No jobs.", problem=('exit_code', ['0'])),
    dict(prefix='0-3', id='deleted', group='check', title='Deleted before the upload (--replace)',
         needs_read=False, optional=True,
         text="Data deleted in the database before the upload: per filegroup its bucket, the tags site and "
              "filegroup, and the range of the call in UTC (1970 .. 2099: all data). 'not run' or 'FAILED': no "
              "file was uploaded.",
         copy=['predicate'], empty="Nothing deleted.", problem=('status', ['deleted'])),
    dict(prefix='1-2', id='no-filetype', group='check', title='Files without filetype', needs_read=False,
         text="Files that no filetype config matches, one row per name pattern (every digit as #). "
              "'reason': no 'filetype_id' matches the name, or a filetype matches the name but its "
              "date range or date format does not fit. The files are in 'All files'.",
         copy=['name_pattern', 'reason', 'example_file'], empty="All files have a filetype."),
    dict(prefix='1-1', id='filetypes', group='check', title='Filetypes of the config', needs_read=False,
         text="Every filetype of the config with the number of files it matched. 'no files': valid in the "
              "scanned period, but no file matched. 'not valid in period': its date range is outside the "
              "scanned year/month.",
         copy=['filetype', 'filetype_id'], empty="No filetypes in the config.",
         problem=('status', ['ok', 'not valid in period', 'ignored'])),
    dict(prefix='3-1', id='not-in-config', group='check', title='Variables not in the config', needs_read=True,
         view=('status', ['not in config']),
         columns=['site', 'filegroup', 'year', 'config_filetype', 'raw_varname', 'units_header', 'years_found',
                  'n_files_found', 'n_files_with_data', 'n_values', 'first_date', 'last_date', 'first_file',
                  'last_file'],
         text="Columns of the data files that are not whitelisted in 'data_vars' of their filetype, so they "
              "are not uploaded. The rows of 'Variables: config and files' with status 'not in config'. "
              "Columns without data are listed with 0 values. Dates in UTC.",
         copy=['raw_varname', 'units_header', 'config_filetype', 'first_file', 'last_file'],
         empty="All variables of the files are in the config."),
    dict(prefix='3-1', id='coverage', group='check', title='Variables: config and files', needs_read=True,
         text="Every variable of 'data_vars' and every column of the files that were read, per filetype. "
              "'data_vars' is a whitelist (allowed variables), files change over time. To check: "
              "'not in config' (in the files, but not allowed, so not uploaded), units_missing (the unit "
              "looked up in units.yaml, units_lookup from units_source, is not there, the variable gets "
              "units '-not-defined-'). Information only: 'not in files', 'in some files', 'no data' (empty "
              "in all files read), units_note (the config unit differs from the file header, often on "
              "purpose). "
              "Dates in UTC.",
         copy=['raw_varname', 'field', 'units_config', 'units_header', 'units_missing', 'first_file', 'last_file'],
         empty="No variables.",
         problem=('status', ['ok', 'not in files', 'in some files', 'no data'], 'units_missing')),
    dict(prefix='3-2', id='units-missing', group='check', title='Units not in units.yaml', needs_read=True,
         text="Units that are not a key in units.yaml, one row per unit. These variables get "
              "units '-not-defined-'. 'source' says if the unit is from the filetype config or the file header. "
              "Per variable: 'Variables: config and files', column units_missing.",
         copy=['unit', 'variables', 'fix'], empty="All units are in units.yaml."),
    dict(prefix='4-0', id='failed-files', group='check', title='Failed files', needs_read=True,
         text="Files that raised an error while they were read or checked. Details are in the log.",
         copy=['filepath', 'error'], empty="No file failed."),
    dict(prefix='4-1', id='db-check', group='check', title='Database check after the upload', needs_read=True,
         text="Uploads only: per series written, the points sent (different timestamps) and the points "
              "the database holds between the first and last timestamp of the run. 'missing' > 0: "
              "points are not in the database. The database can hold more (older uploads of the same series).",
         copy=['measurement', 'field', 'raw_varname', 'missing'], empty="No database check (dry run or nothing written)."),
    dict(prefix='1-4', id='unreadable', group='check', title='Folders and files that could not be read',
         needs_read=False, text="Folders that could not be listed and files that could not be accessed. "
                                "Files in these folders were not scanned.",
         copy=['path', 'error'], empty="All folders and files could be read."),
    dict(prefix='1-0', id='files', group='details', title='All files', needs_read=False,
         text="Every file found in the source folder with its filetype ('-not-defined-' if none, then "
              "'no_filetype_reason' says why).",
         copy=['filename', 'filepath', 'config_filetype'], empty="No files found."),
    dict(prefix='1-3', id='skipped', group='details', title='Skipped files', needs_read=False,
         text="Files that were not scanned because of their extension or name (ignored_extensions, "
              "ignored_strings in the filescanner).",
         copy=['filepath'], empty="No file was skipped."),
    dict(prefix='2-0', id='file-details', group='details', title='Data per file', needs_read=True,
         text="Rows, period and time resolution of each file, and rows or values lost while reading and "
              "cleaning (read_*, clean_*).",
         copy=['filename'], empty="No file was read."),
    dict(prefix='3-0', id='variables', group='details', title='All variables, per file', needs_read=True,
         text="Every variable with data in every file, with the tags it gets in the database. "
              "greenlit False: not in the config.",
         copy=['raw_varname', 'field', 'units', 'filename'], empty="No variables."),
]


# Text of the 'check' column, per column that makes a row 'to check' ({} is the value)
_CHECK_TEXT = {
    'status': "{}",
    'units_missing': "unit not in units.yaml: {}",
    'units_note': "{}",
    'exit_code': "exit code {}",
}


def _read_csv(path: Path) -> tuple[list, list]:
    with open(path, newline='', encoding='utf-8', errors='replace') as f:
        rows = list(csv.reader(f))
    return (rows[0], rows[1:]) if rows else ([], [])


def _read_log(path: Path) -> list[list[str]]:
    """[time, level, message] per log record, lines without time stamp belong to the record before"""
    records = []
    for line in path.read_text(encoding='utf-8', errors='replace').splitlines():
        m = _LOG_LINE.match(line)
        if m:
            records.append([m[1], m[2], m[3]])
        elif records:
            records[-1][2] += '\n' + line
        elif line.strip():
            records.append(['', 'INFO', line])
    return records


def _run_info(run_folder: Path, log: list) -> dict:
    """Run settings and results from the console lines (INFO and higher) of the log"""
    info = dict(run_id=run_folder.name, folder=str(run_folder), title='', version='', started='', period='',
                limits='', source='', bucket='', mode='', configs='', done='', variables='', exit_code=None,
                exit_text='',
                scan_only=False)
    parts = run_folder.parts
    if len(parts) >= 4:
        info['title'] = ' \u00b7 '.join(parts[-4:-1])  # site · datatype · filegroup
    for _, level, msg in log:
        text = msg.strip()
        if level == 'DEBUG':
            if text.startswith('args:') and 'scan_only=True' in text:
                info['scan_only'] = True
            continue
        if text.startswith('dataflow ') and ' | ' in text and not info['version']:
            p = [s.strip() for s in text.split(' | ')]
            info['version'] = p[0].replace('dataflow ', '')
            info['started'] = p[1] if len(p) > 1 else ''
            info['period'] = p[3] if len(p) > 3 else ''
            info['limits'] = ', '.join(p[4:])
        elif text.startswith('source:'):
            info['source'] = text[7:].strip()
        elif text.startswith('bucket:'):
            b = [s.strip() for s in text[7:].split(' | ')]
            info['bucket'] = b[0]
            info['mode'] = b[1] if len(b) > 1 else ''
            if 'SCAN ONLY' in text:
                info['scan_only'] = True
        elif text.startswith('configs:'):
            info['configs'] = text[8:].strip()
        elif text.startswith('Done in '):
            info['done'] = text
        elif text.startswith('variables:'):
            info['variables'] = text[10:].strip()
        else:
            m = re.match(r'Exit code (\d+) \((.*)\)', text)
            if m:
                info['exit_code'], info['exit_text'] = int(m[1]), m[2]
    return info


def build_report(run_folder: Path, info_extra: dict = None, omit: tuple = ()) -> Path:
    """Write 0-1_<run id>_report.html into the run folder, returns its path

    info_extra: values that replace the run info from the log (e.g. for the combined page of
    a scan); omit: ids of sections to leave out. Sections with optional=True are left out
    when their report does not exist.
    """
    run_folder = Path(run_folder)
    logs = sorted(run_folder.glob('0-0_*.log'))
    log = _read_log(logs[0]) if logs else []
    info = _run_info(run_folder, log)
    if logs:
        info['run_id'] = logs[0].stem[4:]  # 0-0_<run id>.log, the folder name can differ (job folders)
    info.update(info_extra or {})

    sections = []
    for s in SECTIONS:
        files = sorted(run_folder.glob(f"{s['prefix']}_*.csv"))
        if s['id'] in omit or (s.get('optional') and not files):
            continue
        columns, rows = _read_csv(files[0]) if files else ([], [])
        # A view: some rows and columns of a report (e.g. the variables not in the config of 3-1)
        if s.get('view') and columns:
            col, values = s['view']
            ci = columns.index(col) if col in columns else None
            rows = [r for r in rows if ci is not None and r[ci] in values]
            keep = [columns.index(c) for c in s.get('columns', columns) if c in columns]
            columns = [columns[i] for i in keep]
            rows = [[r[i] for i in keep] for r in rows]
        # Rows that need a look (e.g. status not 'ok'), for the counts and the 'Only problems' button
        problems = None
        if s.get('problem') and columns:
            col, ok_values, *note_cols = s['problem']
            ci = columns.index(col) if col in columns else None
            nis = [columns.index(n) for n in note_cols if n in columns]
            # Why a row needs a look, as the first column 'check' (only on the page, not in the CSV)
            reasons = []
            for r in rows:
                why = []
                if ci is not None and r[ci] not in ok_values:
                    why.append(_CHECK_TEXT.get(col, f"{col}: {{}}").format(r[ci]))
                why += [_CHECK_TEXT.get(columns[n], f"{columns[n]}: {{}}").format(r[n]) for n in nis if r[n]]
                reasons.append('; '.join(why))
            problems = [i for i, why in enumerate(reasons) if why]
            if problems:  # No empty column when all is fine
                columns = ['check'] + columns
                rows = [[why] + r for why, r in zip(reasons, rows)]
        n_check = len(problems) if problems is not None else len(rows)
        if info['scan_only'] and s['needs_read']:
            status = 'skipped'  # Files were not read, so the report does not exist
        elif s['group'] == 'check':
            status = 'warn' if n_check else 'ok'
        else:
            status = 'info'
        sections.append(dict(id=s['id'], group=s['group'], title=s['title'], text=s['text'], empty=s['empty'],
                             copy=s['copy'], status=status, columns=columns, rows=rows, problems=problems,
                             file=files[0].name if files else '', path=str(files[0]) if files else ''))

    data = dict(info=info, sections=sections, log=log,
                logfile=logs[0].name if logs else '', logpath=str(logs[0]) if logs else '')
    # '</' would end the script element early
    payload = json.dumps(data, ensure_ascii=False, separators=(',', ':')).replace('</', '<\\/')
    page = _TEMPLATE.replace('__TITLE__', _html_escape(f"{info['title'] or info['run_id']} | dataflow"))
    page = page.replace('/*__DATA__*/', payload)
    out = run_folder / f"0-1_{info['run_id']}_report.html"
    out.write_text(page, encoding='utf-8')
    return out


def _html_escape(s: str) -> str:
    return s.replace('&', '&amp;').replace('<', '&lt;').replace('>', '&gt;').replace('"', '&quot;')


def main():
    parser = argparse.ArgumentParser(description="Build the HTML page of dataflow run folders")
    parser.add_argument('run_folders', nargs='+', help="Run folders (with the reports and the log)")
    args = parser.parse_args()
    code = 0
    for folder in args.run_folders:
        try:
            print(build_report(Path(folder)))
        except Exception as e:
            print(f"ERROR: {folder}: {type(e).__name__}: {e}", file=sys.stderr)
            code = 1
    sys.exit(code)


_TEMPLATE = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>__TITLE__</title>
<style>
:root {
  --bg: #f5f6f8; --panel: #ffffff; --text: #1b2230; --muted: #5f6b7c; --faint: #8a95a5;
  --line: #e4e8ee; --line-strong: #d3d9e2; --hover: #f2f5f9; --code: #eef1f6;
  --accent: #2563eb; --accent-soft: #e8efff;
  --ok: #18794e; --ok-soft: #e3f4ea; --warn: #a15c07; --warn-soft: #fdf0dc;
  --err: #c0392b; --err-soft: #fbe7e5; --skip: #6b7280; --skip-soft: #eef0f3;
  --shadow: 0 1px 2px rgba(16,24,40,.04), 0 1px 3px rgba(16,24,40,.06);
  --mono: "Cascadia Code", "JetBrains Mono", Consolas, ui-monospace, monospace;
  --sans: "Segoe UI", -apple-system, system-ui, Roboto, "Helvetica Neue", Arial, sans-serif;
}
@media (prefers-color-scheme: dark) {
  :root {
    --bg: #0f1218; --panel: #171b23; --text: #e6e9ef; --muted: #a0a9b8; --faint: #77808f;
    --line: #262c37; --line-strong: #323a47; --hover: #1d222c; --code: #1f2430;
    --accent: #6d9bff; --accent-soft: #1c2740;
    --ok: #4cc38a; --ok-soft: #15291f; --warn: #f0b45b; --warn-soft: #2e2414;
    --err: #ff7b6e; --err-soft: #34191a; --skip: #9aa3b1; --skip-soft: #22262e;
    --shadow: none;
  }
}
* { box-sizing: border-box; }
html { scroll-behavior: smooth; scroll-padding-top: 16px; }
body { margin: 0; background: var(--bg); color: var(--text); font: 14px/1.5 var(--sans); }
code, .mono { font-family: var(--mono); font-size: 12.5px; }

/* Layout */
.side { position: fixed; inset: 0 auto 0 0; width: 272px; overflow-y: auto; padding: 22px 14px 28px;
        background: var(--panel); border-right: 1px solid var(--line); }
main { margin-left: 272px; padding: 30px 36px 80px; max-width: 1500px; }
@media (max-width: 900px) { .side { position: static; width: auto; border-right: 0; border-bottom: 1px solid var(--line); }
                            main { margin-left: 0; padding: 20px 16px 60px; } }

/* Sidebar */
.brand { display: flex; align-items: center; gap: 9px; padding: 0 8px 16px; font-weight: 650; letter-spacing: -.01em; }
.brand .logo { width: 26px; height: 26px; border-radius: 7px; background: linear-gradient(135deg, var(--accent), #7c3aed);
               display: grid; place-items: center; color: #fff; font-size: 13px; font-weight: 700; }
.brand small { display: block; font-weight: 500; color: var(--faint); font-size: 11.5px; letter-spacing: 0; }
.nav-group { margin: 16px 0 4px; padding: 0 8px; font-size: 11px; font-weight: 650; letter-spacing: .06em;
             text-transform: uppercase; color: var(--faint); }
.nav a { display: flex; align-items: center; gap: 8px; padding: 6px 8px; border-radius: 7px; color: var(--text);
         text-decoration: none; font-size: 13.5px; }
.nav a:hover { background: var(--hover); }
.nav a.active { background: var(--accent-soft); color: var(--accent); font-weight: 600; }
.nav a .label { flex: 1; min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.dot { width: 8px; height: 8px; border-radius: 50%; flex: none; background: var(--line-strong); }
.dot.ok { background: var(--ok); } .dot.warn { background: var(--warn); } .dot.err { background: var(--err); }
.dot.skip { background: transparent; border: 1.5px solid var(--skip); }
.count { font-size: 11.5px; font-variant-numeric: tabular-nums; color: var(--muted); background: var(--hover);
         border-radius: 999px; padding: 0 7px; }
.count.warn { color: var(--warn); background: var(--warn-soft); font-weight: 600; }
.count.err { color: var(--err); background: var(--err-soft); font-weight: 600; }

/* Header */
.eyebrow { font-size: 12px; font-weight: 600; letter-spacing: .05em; text-transform: uppercase; color: var(--faint); }
h1 { margin: 4px 0 6px; font-size: 26px; letter-spacing: -.02em; line-height: 1.25; }
.runid { display: inline-flex; align-items: center; gap: 6px; color: var(--muted); }
.chips { display: flex; flex-wrap: wrap; gap: 8px; margin: 16px 0 4px; }
.chip { display: inline-flex; align-items: center; gap: 6px; padding: 4px 10px; border-radius: 999px;
        background: var(--panel); border: 1px solid var(--line); font-size: 12.5px; color: var(--muted); }
.chip b { color: var(--text); font-weight: 600; }
.chip.ok { border-color: transparent; background: var(--ok-soft); color: var(--ok); }
.chip.warn { border-color: transparent; background: var(--warn-soft); color: var(--warn); }
.chip.err { border-color: transparent; background: var(--err-soft); color: var(--err); }
.chip.ok b, .chip.warn b, .chip.err b { color: inherit; }

/* Cards */
.cards { display: grid; grid-template-columns: repeat(auto-fill, minmax(178px, 1fr)); gap: 12px; margin: 22px 0 8px; }
.card { background: var(--panel); border: 1px solid var(--line); border-radius: 12px; padding: 14px 16px;
        box-shadow: var(--shadow); text-decoration: none; color: inherit; transition: border-color .15s, transform .15s; }
a.card:hover { border-color: var(--line-strong); transform: translateY(-1px); }
.card .k { font-size: 12.5px; color: var(--muted); }
.card .v { font-size: 26px; font-weight: 650; letter-spacing: -.02em; font-variant-numeric: tabular-nums; margin-top: 2px; }
.card .s { font-size: 12px; color: var(--faint); margin-top: 2px; }
.card.warn .v { color: var(--warn); } .card.err .v { color: var(--err); } .card.ok .v { color: var(--ok); }

/* Panels */
.panel { background: var(--panel); border: 1px solid var(--line); border-radius: 14px; box-shadow: var(--shadow);
         margin-top: 22px; overflow: hidden; }
.panel-head { padding: 18px 20px 12px; }
.panel-title { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
.panel-title h2 { margin: 0; font-size: 17px; letter-spacing: -.01em; }
.panel-text { margin: 6px 0 0; color: var(--muted); max-width: 900px; }
.badge { font-size: 12px; font-weight: 600; padding: 1px 9px; border-radius: 999px; font-variant-numeric: tabular-nums; }
.badge.ok { background: var(--ok-soft); color: var(--ok); } .badge.warn { background: var(--warn-soft); color: var(--warn); }
.badge.err { background: var(--err-soft); color: var(--err); } .badge.info { background: var(--hover); color: var(--muted); }
.badge.skip { background: var(--skip-soft); color: var(--skip); }
.source { display: inline-flex; align-items: center; gap: 4px; margin-left: auto; font-size: 12px; color: var(--faint); }
.source code { color: var(--muted); }
.toolbar { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; padding: 10px 20px;
           border-top: 1px solid var(--line); background: color-mix(in srgb, var(--panel) 70%, var(--bg)); }
.search { position: relative; flex: 1; min-width: 200px; max-width: 420px; }
.search svg { position: absolute; left: 10px; top: 50%; transform: translateY(-50%); color: var(--faint); }
.search input { width: 100%; padding: 7px 10px 7px 32px; border: 1px solid var(--line-strong); border-radius: 8px;
                background: var(--panel); color: var(--text); font: inherit; font-size: 13px; outline: none; }
.search input:focus { border-color: var(--accent); box-shadow: 0 0 0 3px var(--accent-soft); }
.meta { color: var(--muted); font-size: 12.5px; font-variant-numeric: tabular-nums; }
.spacer { flex: 1; }
.btn { display: inline-flex; align-items: center; gap: 6px; padding: 6px 11px; border-radius: 8px; cursor: pointer;
       border: 1px solid var(--line-strong); background: var(--panel); color: var(--text); font: inherit; font-size: 13px; }
.btn:hover { background: var(--hover); }
.btn.primary { background: var(--accent); border-color: var(--accent); color: #fff; }
.btn.primary:hover { filter: brightness(1.07); }
.seg { display: inline-flex; border: 1px solid var(--line-strong); border-radius: 8px; overflow: hidden; }
.seg button { border: 0; background: var(--panel); color: var(--muted); padding: 6px 11px; font: inherit; font-size: 13px; cursor: pointer; }
.seg button + button { border-left: 1px solid var(--line-strong); }
.seg button.on { background: var(--accent-soft); color: var(--accent); font-weight: 600; }
.icon-btn { display: inline-grid; place-items: center; width: 24px; height: 24px; border-radius: 6px; border: 0;
            background: transparent; color: var(--faint); cursor: pointer; flex: none; }
.icon-btn:hover { background: var(--hover); color: var(--accent); }

/* Tables */
.table-wrap { overflow: auto; max-height: 72vh; border-top: 1px solid var(--line); }
table { border-collapse: separate; border-spacing: 0; width: 100%; font-size: 13px; }
th { position: sticky; top: 0; z-index: 1; background: var(--panel); text-align: left; font-weight: 600; font-size: 12px;
     color: var(--muted); padding: 9px 12px; border-bottom: 1px solid var(--line-strong); white-space: nowrap;
     cursor: pointer; user-select: none; }
th:hover { color: var(--text); }
th .arrow { color: var(--accent); margin-left: 3px; }
td { padding: 7px 12px; border-bottom: 1px solid var(--line); white-space: nowrap; max-width: 440px;
     overflow: hidden; text-overflow: ellipsis; vertical-align: middle; }
tbody tr:hover td { background: var(--hover); }
td.num { text-align: right; font-variant-numeric: tabular-nums; }
td.cc { font-family: var(--mono); font-size: 12.5px; }
td.cc .cell { display: flex; align-items: center; gap: 4px; }
td.cc .cell span { overflow: hidden; text-overflow: ellipsis; }
td.cc .icon-btn { opacity: 0; }
tr:hover td.cc .icon-btn { opacity: 1; }
.pill { display: inline-block; padding: 0 7px; border-radius: 999px; font-size: 12px; font-family: var(--sans); }
.pill.warn { background: var(--warn-soft); color: var(--warn); }
.pill.muted { background: var(--hover); color: var(--muted); }
.pill.ok { background: var(--ok-soft); color: var(--ok); }
a.link { color: var(--accent); font-weight: 600; text-decoration: none; }
a.link:hover { text-decoration: underline; }
.btn.on { background: var(--accent-soft); border-color: var(--accent); color: var(--accent); font-weight: 600; }
.more { padding: 10px 20px; display: flex; gap: 10px; align-items: center; border-top: 1px solid var(--line); }
.empty { display: flex; align-items: center; gap: 10px; padding: 18px 20px; border-top: 1px solid var(--line); color: var(--muted); }
.empty .tick { width: 22px; height: 22px; border-radius: 50%; display: grid; place-items: center; background: var(--ok-soft); color: var(--ok); }
.empty.skip .tick { background: var(--skip-soft); color: var(--skip); }

/* Log */
.log { max-height: 75vh; overflow: auto; border-top: 1px solid var(--line); font-family: var(--mono); font-size: 12.5px; padding: 6px 0; }
.ll { display: grid; grid-template-columns: 74px 70px 1fr; gap: 8px; padding: 1px 20px; white-space: pre-wrap; word-break: break-word; }
.ll:hover { background: var(--hover); }
.ll .t { color: var(--faint); }
.ll .lv { font-size: 11px; font-weight: 650; letter-spacing: .03em; padding-top: 1px; }
.lv.DEBUG { color: var(--faint); } .lv.INFO { color: var(--accent); } .lv.WARNING { color: var(--warn); }
.lv.ERROR, .lv.CRITICAL { color: var(--err); }
.ll.WARNING { background: color-mix(in srgb, var(--warn-soft) 55%, transparent); }
.ll.ERROR, .ll.CRITICAL { background: color-mix(in srgb, var(--err-soft) 60%, transparent); }
.ll.DEBUG .m { color: var(--muted); }
mark { background: #ffe58a; color: inherit; border-radius: 2px; }
@media (prefers-color-scheme: dark) { mark { background: #6b5a12; } }

/* Notes list (warnings on the overview) */
.notes { list-style: none; margin: 0; padding: 4px 0; border-top: 1px solid var(--line); }
.notes li { display: grid; grid-template-columns: 74px 70px 1fr auto; gap: 8px; align-items: start; padding: 6px 20px; font-size: 13px; }
.notes li + li { border-top: 1px solid var(--line); }
.notes .t { color: var(--faint); font-family: var(--mono); font-size: 12px; padding-top: 1px; }
.notes .m { white-space: pre-wrap; word-break: break-word; }

.flash { animation: flash 1.4s ease-out; }
@keyframes flash { 0%, 30% { box-shadow: 0 0 0 3px var(--accent); } 100% { box-shadow: 0 0 0 3px transparent; } }
.toast { position: fixed; right: 22px; bottom: 22px; background: var(--text); color: var(--bg); padding: 9px 14px;
         border-radius: 9px; font-size: 13px; box-shadow: 0 6px 24px rgba(0,0,0,.18); opacity: 0;
         transform: translateY(8px); transition: opacity .18s, transform .18s; pointer-events: none; z-index: 10; }
.toast.show { opacity: 1; transform: none; }
.foot { margin-top: 36px; color: var(--faint); font-size: 12px; }
</style>
</head>
<body>
<nav class="side" id="side"></nav>
<main id="main"></main>
<div class="toast" id="toast"></div>
<script type="application/json" id="data">/*__DATA__*/</script>
<script>
(function () {
'use strict';
const D = JSON.parse(document.getElementById('data').textContent);
const I = D.info;
const PAGE = 200;     // table rows shown at first, more with 'Show more'
const LOGPAGE = 1500; // log lines shown at first

const ICON_COPY = '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="9" y="9" width="12" height="12" rx="2"/><path d="M5 15H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v1"/></svg>';
const ICON_SEARCH = '<svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><circle cx="11" cy="11" r="7"/><path d="m20 20-3.5-3.5"/></svg>';
const ICON_TICK = '<svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="3" stroke-linecap="round" stroke-linejoin="round"><path d="M20 6 9 17l-5-5"/></svg>';
const ICON_DASH = '<svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="3" stroke-linecap="round"><path d="M6 12h12"/></svg>';

const esc = s => String(s).replace(/[&<>"]/g, c => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;'}[c]));
const fmt = n => Number(n).toLocaleString('en-US').replace(/,/g, '\u2009');
const $ = (sel, root) => (root || document).querySelector(sel);

// Copy, with a fallback for browsers that block the clipboard API on file:// pages
const copies = [];  // texts of the copy buttons, by index
function copyBtn(text, label, cls) {
  copies.push([text, label]);
  return `<button class="${cls || 'icon-btn'}" data-copy="${copies.length - 1}" title="Copy">${ICON_COPY}${cls ? ' Copy' : ''}</button>`;
}
async function copyText(text, label) {
  try { await navigator.clipboard.writeText(text); }
  catch (e) {
    const ta = document.createElement('textarea');
    ta.value = text; ta.style.position = 'fixed'; ta.style.opacity = '0';
    document.body.appendChild(ta); ta.select(); document.execCommand('copy'); ta.remove();
  }
  toast(label || 'Copied');
}
let toastTimer;
function toast(msg) {
  const t = $('#toast'); t.textContent = msg; t.classList.add('show');
  clearTimeout(toastTimer); toastTimer = setTimeout(() => t.classList.remove('show'), 1600);
}
const tsvCell = v => String(v).replace(/[\t\r\n]+/g, ' ');
const toTsv = (cols, rows) => [cols, ...rows].map(r => r.map(tsvCell).join('\t')).join('\n');

// Sections
const S = D.sections;
const sec = id => S.find(s => s.id === id);
const nRows = id => (sec(id) ? sec(id).rows.length : 0);
const nCheck = s => (s.problems ? s.problems.length : s.rows.length);  // rows that need a look
const nNote = (id, col) => { const s = sec(id); if (!s) return 0; const i = s.columns.indexOf(col); return i < 0 ? 0 : s.rows.filter(r => r[i]).length; };
const nStatus = (id, value) => { const s = sec(id); if (!s) return 0; const i = s.columns.indexOf('status'); return i < 0 ? 0 : s.rows.filter(r => r[i] === value).length; };
const statusOf = s => s.status === 'warn' && s.id === 'failed-files' ? 'err' : s.status;
const warnings = D.log.filter(r => r[1] === 'WARNING' || r[1] === 'ERROR' || r[1] === 'CRITICAL');

function files() {
  const s = sec('files'); if (!s || !s.columns.length) return null;
  const ix = s.columns.indexOf('config_filetype');
  const none = ix < 0 ? 0 : s.rows.filter(r => r[ix] === '-not-defined-').length;
  return {all: s.rows.length, none};
}

// Sidebar
function buildNav() {
  const exitCls = I.exit_code === 0 ? 'ok' : I.exit_code === 2 ? 'warn' : I.exit_code == null ? '' : 'err';
  let h = `<div class="brand"><div class="logo">df</div><div>dataflow report<small>${esc(I.version ? 'v' + I.version : '')}</small></div></div>`;
  h += '<div class="nav-group">Run</div><div class="nav">';
  h += `<a href="#overview"><span class="dot ${exitCls}"></span><span class="label">Overview</span></a>`;
  h += `<a href="#notes"><span class="dot ${warnings.length ? 'warn' : 'ok'}"></span><span class="label">Warnings</span><span class="count ${warnings.length ? 'warn' : ''}">${warnings.length}</span></a></div>`;
  for (const [group, label] of [['check', 'To check'], ['details', 'Details']]) {
    h += `<div class="nav-group">${label}</div><div class="nav">`;
    for (const s of S.filter(s => s.group === group)) {
      const st = statusOf(s);
      const cnt = st === 'skipped' ? '\u2013' : fmt(s.group === 'check' ? nCheck(s) : s.rows.length);
      const ccls = st === 'warn' ? 'warn' : st === 'err' ? 'err' : '';
      h += `<a href="#${s.id}"><span class="dot ${st === 'skipped' ? 'skip' : st === 'info' ? '' : st}"></span><span class="label">${esc(s.title)}</span><span class="count ${ccls}">${cnt}</span></a>`;
    }
    h += '</div>';
  }
  h += `<div class="nav-group">Log</div><div class="nav"><a href="#log"><span class="dot"></span><span class="label">Log file</span><span class="count">${fmt(D.log.length)}</span></a></div>`;
  $('#side').innerHTML = h;
}

// Header and overview
function buildOverview() {
  const f = files();
  const exitCls = I.exit_code === 0 ? 'ok' : I.exit_code === 2 ? 'warn' : I.exit_code == null ? '' : 'err';
  let h = `<section id="overview"><div class="eyebrow">${I.scan_only ? 'File scan' : 'Dry run'} \u00b7 ${esc(I.started)}</div>`;
  h += `<h1>${esc(I.title || I.run_id)}</h1>`;
  h += `<div class="runid"><code>${esc(I.run_id)}</code>${copyBtn(I.run_id, 'Run id copied')}</div>`;
  h += '<div class="chips">';
  if (I.exit_code != null) h += `<span class="chip ${exitCls}">Exit code <b>${I.exit_code}</b> ${esc(I.exit_text)}</span>`;
  if (I.period) h += `<span class="chip">Period <b>${esc(I.period)}</b></span>`;
  if (I.limits) h += `<span class="chip">Limits <b>${esc(I.limits)}</b></span>`;
  if (I.mode) h += `<span class="chip">${esc(I.mode)}</span>`;
  if (I.bucket) h += `<span class="chip">Bucket <b>${esc(I.bucket)}</b></span>`;
  if (I.done) h += `<span class="chip">${esc(I.done)}</span>`;
  h += '</div>';
  h += '<div class="chips">';
  if (I.source) h += `<span class="chip">Source <code>${esc(I.source)}</code>${copyBtn(I.source, 'Source folder copied')}</span>`;
  if (I.configs) h += `<span class="chip">Configs <code>${esc(I.configs)}</code>${copyBtn(I.configs, 'Configs folder copied')}</span>`;
  h += `<span class="chip">Run folder <code>${esc(I.folder)}</code>${copyBtn(I.folder, 'Run folder copied')}</span>`;
  h += '</div>';

  const card = (href, k, v, s, cls) => `<a class="card ${cls || ''}" href="#${href}"><div class="k">${k}</div><div class="v">${v}</div><div class="s">${s}</div></a>`;
  h += '<div class="cards">';
  if (f) {
    h += card('files', 'Files found', fmt(f.all), `${fmt(f.all - f.none)} with filetype`);
    h += card('no-filetype', 'Without filetype', fmt(f.none), `${fmt(nRows('no-filetype'))} name patterns`, f.none ? 'warn' : 'ok');
  }
  const skipped = I.scan_only;
  const nNotIn = nStatus('coverage', 'not in config');
  h += card('not-in-config', 'Variables not in config', skipped ? '\u2013' : fmt(nNotIn),
            skipped ? 'files not read' : 'not uploaded', skipped ? '' : nNotIn ? 'warn' : 'ok');
  // Whitelist variables that are not in the files read: information, not a problem
  const nMissing = nStatus('coverage', 'not in files'), nEmpty = nStatus('coverage', 'no data');
  h += card('coverage', 'Allowed vars not in files', skipped ? '\u2013' : fmt(nMissing + nEmpty),
            skipped ? 'files not read' : `${fmt(nMissing)} missing, ${fmt(nEmpty)} empty (info)`, '');
  h += card('filetypes', 'Filetypes without files', fmt(nStatus('filetypes', 'no files')),
            `of ${fmt(nRows('filetypes'))} filetypes`, nStatus('filetypes', 'no files') ? 'warn' : 'ok');
  h += card('units-missing', 'Units not in units.yaml', skipped ? '\u2013' : fmt(nRows('units-missing')),
            skipped ? 'files not read' : `${fmt(nNote('coverage', 'units_missing'))} variables`, skipped ? '' : nRows('units-missing') ? 'warn' : 'ok');
  h += card('failed-files', 'Failed files', skipped ? '\u2013' : fmt(nRows('failed-files')),
            skipped ? 'files not read' : 'errors while reading', skipped ? '' : nRows('failed-files') ? 'err' : 'ok');
  h += card('notes', 'Warnings', fmt(warnings.length), 'in the log', warnings.length ? 'warn' : 'ok');
  h += '</div></section>';

  // Warnings and errors of the log
  h += `<section class="panel" id="notes"><div class="panel-head"><div class="panel-title"><h2>Warnings and errors</h2>`;
  h += `<span class="badge ${warnings.length ? 'warn' : 'ok'}">${warnings.length}</span>`;
  if (warnings.length) h += `<span class="source">${copyBtn(warnings.map(r => `${r[0]} ${r[1]} ${r[2]}`).join('\n'), 'Warnings copied', 'btn')}</span>`;
  h += `</div><p class="panel-text">The lines of the log with level WARNING or ERROR (the console shows the same).</p></div>`;
  if (warnings.length) {
    h += '<ul class="notes">' + warnings.map(r => `<li><span class="t">${esc(r[0])}</span><span class="lv ${r[1]}">${r[1]}</span><span class="m">${esc(r[2])}</span>${copyBtn(r[2], 'Line copied')}</li>`).join('') + '</ul>';
  } else {
    h += `<div class="empty"><span class="tick">${ICON_TICK}</span>No warnings or errors.</div>`;
  }
  h += '</section>';
  return h;
}

// Table sections
const state = {};
function isNumCol(rows, i) {
  let seen = 0;
  for (const r of rows) { const v = r[i]; if (v === '' || v == null) continue; if (isNaN(Number(v))) return false; if (++seen > 200) break; }
  return seen > 0;
}
function sectionShell(s) {
  const st = statusOf(s);
  const badge = st === 'skipped' ? '<span class="badge skip">not checked</span>'
    : `<span class="badge info">${fmt(s.rows.length)} ${s.rows.length === 1 ? 'row' : 'rows'}</span>`
      + (s.group !== 'check' ? '' : `<span class="badge ${nCheck(s) ? (st === 'err' ? 'err' : 'warn') : 'ok'}">${nCheck(s) ? fmt(nCheck(s)) + ' to check' : 'all good'}</span>`);
  let h = `<section class="panel" id="${s.id}"><div class="panel-head"><div class="panel-title"><h2>${esc(s.title)}</h2>${badge}`;
  if (s.file) h += `<span class="source"><code>${esc(s.file)}</code>${copyBtn(s.path, 'File path copied')}</span>`;
  h += `</div><p class="panel-text">${esc(s.text)}</p></div>`;
  if (st === 'skipped') {
    h += `<div class="empty skip"><span class="tick">${ICON_DASH}</span>Not checked: the files were not read (--files-only).</div></section>`;
    return h;
  }
  if (!s.rows.length) {
    h += `<div class="empty"><span class="tick">${ICON_TICK}</span>${esc(s.empty)}</div></section>`;
    return h;
  }
  h += `<div class="toolbar"><label class="search">${ICON_SEARCH}<input type="search" placeholder="Filter rows\u2026" data-filter="${s.id}"></label>`;
  h += `<span class="meta" data-meta="${s.id}"></span><span class="spacer"></span>`;
  if (s.problems) h += `<button class="btn" data-problems="${s.id}" title="Show only the rows that need a look">Only to check</button>`;
  if (s.id === 'not-in-config' || s.id === 'coverage') h += `<button class="btn" data-yaml="${s.id}" title="Draft data_vars entries for the variables not in the config (of the rows shown), to paste into the filetype config">${ICON_COPY} Copy as data_vars draft</button>`;
  h += `<button class="btn primary" data-copytable="${s.id}" title="Copy the rows shown (filter applied) as tab-separated text, pastes into Excel">${ICON_COPY} Copy table</button></div>`;
  h += `<div class="table-wrap"><table><thead><tr>${s.columns.map((c, i) => `<th data-sort="${s.id}" data-col="${i}">${esc(c)}<span class="arrow" data-arrow="${s.id}-${i}"></span></th>`).join('')}</tr></thead><tbody data-body="${s.id}"></tbody></table></div>`;
  h += `<div class="more" data-more="${s.id}"></div></section>`;
  return h;
}
function cellHtml(s, v, i) {
  const col = s.columns[i];
  let inner = esc(v);
  if (/^-not-[a-z-]+-$/.test(v)) inner = `<span class="pill warn">${esc(v)}</span>`;
  else if (col === 'status' && v) inner = `<span class="pill ${v === 'ok' ? 'ok' : (v === 'not valid in period' || v === 'ignored') ? 'muted' : 'warn'}">${esc(v)}</span>`;
  else if (col === 'units_note' && v) inner = `<span class="pill warn">${esc(v)}</span>`;
  else if (col === 'check') inner = v ? `<span class="pill warn">${esc(v)}</span>` : '';
  else if (col === 'in_config') inner = `<span class="pill ${v === 'True' ? 'ok' : 'warn'}">${v === 'True' ? 'yes' : 'no'}</span>`;
  else if (v === 'False' && col === 'greenlit') inner = '<span class="pill muted">False</span>';
  else if (col === 'report' && v) return `<td><a class="link" href="${esc(v)}">open page</a></td>`;
  else if (col === 'exit_code' && v !== '') inner = `<span class="pill ${v === '0' ? 'ok' : v === '2' ? 'warn' : 'warn'}">${esc(v)}</span>`;
  if (state[s.id].copyCols.has(i) && v !== '') {
    copies.push([v, `${col} copied`]);
    return `<td class="cc" title="${esc(v)}"><div class="cell"><span>${inner}</span><button class="icon-btn" data-copy="${copies.length - 1}" title="Copy">${ICON_COPY}</button></div></td>`;
  }
  return `<td class="${state[s.id].numCols.has(i) ? 'num' : ''}" title="${esc(v)}">${inner}</td>`;
}
function view(s) {
  const st = state[s.id];
  let rows = s.rows;
  if (st.onlyProblems && s.problemSet) rows = rows.filter((r, i) => s.problemSet.has(i));
  if (st.filter) { const q = st.filter.toLowerCase(); rows = rows.filter(r => r.join('\u0001').toLowerCase().includes(q)); }
  if (st.sortCol != null) {
    const i = st.sortCol, num = st.numCols.has(i), d = st.sortDir;
    rows = rows.slice().sort((a, b) => {
      const x = a[i], y = b[i];
      if (num) return ((x === '' ? -Infinity : Number(x)) - (y === '' ? -Infinity : Number(y))) * d;
      return x.localeCompare(y, undefined, {numeric: true}) * d;
    });
  }
  return rows;
}
function renderTable(id) {
  const s = sec(id), st = state[id], rows = view(s);
  st.rows = rows;
  const shown = rows.slice(0, st.limit);
  $(`[data-body="${id}"]`).innerHTML = shown.map(r => `<tr>${r.map((v, i) => cellHtml(s, v, i)).join('')}</tr>`).join('');
  $(`[data-meta="${id}"]`).textContent = rows.length === s.rows.length ? `${fmt(rows.length)} rows` : `${fmt(rows.length)} of ${fmt(s.rows.length)} rows`;
  const more = $(`[data-more="${id}"]`);
  if (rows.length > shown.length) {
    more.style.display = '';
    more.innerHTML = `<span class="meta">Showing ${fmt(shown.length)} of ${fmt(rows.length)}</span><button class="btn" data-showmore="${id}">Show ${fmt(Math.min(PAGE * 5, rows.length - shown.length))} more</button><button class="btn" data-showall="${id}">Show all</button>`;
  } else { more.style.display = 'none'; more.innerHTML = ''; }
  s.columns.forEach((_, i) => { const a = $(`[data-arrow="${id}-${i}"]`); if (a) a.textContent = st.sortCol === i ? (st.sortDir > 0 ? '\u25B2' : '\u25BC') : ''; });
}
function yamlDraft(s) {
  const c = n => s.columns.indexOf(n);
  const seen = new Set(), lines = [];
  let ft = null;
  for (const r of state[s.id].rows) {
    if (c('status') >= 0 && r[c('status')] !== 'not in config') continue;
    const name = r[c('raw_varname')];
    if (r[c('config_filetype')] !== ft) {
      ft = r[c('config_filetype')];
      lines.push(`# ${ft}: add below 'data_vars:'. Set 'field' by the naming convention and`,
                 `# replace 'XXX' (otherwise the variable is uploaded to measurement XXX).`);
    }
    if (seen.has(ft + name)) continue; seen.add(ft + name);
    lines.push(`    ${name}: { field: ${name}, units: false, measurement: XXX }  # file header units: ${r[c('units_header')]}, from ${r[c('first_date')].slice(0, 10) || '?'}`);
  }
  return lines.join('\n');
}

// Log
const logState = {filter: '', level: 'info', limit: LOGPAGE};
const LEVELS = {debug: ['DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL'], info: ['INFO', 'WARNING', 'ERROR', 'CRITICAL'], warn: ['WARNING', 'ERROR', 'CRITICAL']};
function logShell() {
  let h = `<section class="panel" id="log"><div class="panel-head"><div class="panel-title"><h2>Log file</h2><span class="badge info">${fmt(D.log.length)} lines</span>`;
  if (D.logfile) h += `<span class="source"><code>${esc(D.logfile)}</code>${copyBtn(D.logpath, 'File path copied')}</span>`;
  h += `</div><p class="panel-text">All details of the run. 'Console' shows what the console showed, 'All' adds the details (DEBUG).</p></div>`;
  h += `<div class="toolbar"><label class="search">${ICON_SEARCH}<input type="search" placeholder="Filter lines\u2026" id="logfilter"></label>`;
  h += `<div class="seg" id="loglevel"><button data-level="warn">Warnings</button><button data-level="info" class="on">Console</button><button data-level="debug">All</button></div>`;
  h += `<span class="meta" id="logmeta"></span><span class="spacer"></span><button class="btn primary" id="logcopy" title="Copy the lines shown (filter applied)">${ICON_COPY} Copy log</button></div>`;
  h += `<div class="log" id="logbody"></div><div class="more" id="logmore"></div></section>`;
  return h;
}
function logRows() {
  const lv = LEVELS[logState.level], q = logState.filter.toLowerCase();
  return D.log.filter(r => lv.includes(r[1]) && (!q || r[2].toLowerCase().includes(q)));
}
function renderLog() {
  const rows = logRows(), shown = rows.slice(0, logState.limit), q = logState.filter;
  const hl = s => { const e = esc(s); if (!q) return e; const re = new RegExp(esc(q).replace(/[.*+?^${}()|[\]\\]/g, '\\$&'), 'gi'); return e.replace(re, m => `<mark>${m}</mark>`); };
  $('#logbody').innerHTML = shown.map(r => `<div class="ll ${r[1]}"><span class="t">${esc(r[0])}</span><span class="lv ${r[1]}">${r[1]}</span><span class="m">${hl(r[2])}</span></div>`).join('');
  $('#logmeta').textContent = `${fmt(rows.length)} of ${fmt(D.log.length)} lines`;
  const more = $('#logmore');
  if (rows.length > shown.length) {
    more.style.display = '';
    more.innerHTML = `<span class="meta">Showing ${fmt(shown.length)} of ${fmt(rows.length)}</span><button class="btn" id="logshowall">Show all</button>`;
  } else { more.style.display = 'none'; more.innerHTML = ''; }
}

// Page
function build() {
  buildNav();
  let h = buildOverview();
  for (const s of S) {
    if (s.problems) s.problemSet = new Set(s.problems);
    state[s.id] = {filter: '', onlyProblems: false, sortCol: null, sortDir: 1, limit: PAGE, rows: s.rows,
                   copyCols: new Set(s.copy.map(c => s.columns.indexOf(c)).filter(i => i >= 0)),
                   numCols: new Set(s.columns.map((_, i) => i).filter(i => isNumCol(s.rows, i)))};
    h += sectionShell(s);
  }
  h += logShell();
  h += `<p class="foot">Built from the reports and the log of the run folder. Tables are copied as tab-separated text (paste into Excel or a text editor).</p>`;
  $('#main').innerHTML = h;
  for (const s of S) if (s.rows.length && statusOf(s) !== 'skipped') renderTable(s.id);
  renderLog();
}
build();

// Events (one listener for the whole page)
document.addEventListener('click', e => {
  const b = e.target.closest('button, th[data-sort]');
  if (!b) return;
  const d = b.dataset;
  if (d.copy != null) { const [t, l] = copies[+d.copy]; copyText(t, l); }
  else if (d.copytable) { const s = sec(d.copytable); copyText(toTsv(s.columns, state[s.id].rows), `${fmt(state[s.id].rows.length)} rows copied`); }
  else if (d.problems) { const st = state[d.problems]; st.onlyProblems = !st.onlyProblems; st.limit = PAGE; b.classList.toggle('on', st.onlyProblems); renderTable(d.problems); }
  else if (d.yaml) { copyText(yamlDraft(sec(d.yaml)), 'data_vars draft copied'); }
  else if (d.sort) {
    const st = state[d.sort], i = +d.col;
    if (st.sortCol === i) { if (st.sortDir > 0) st.sortDir = -1; else { st.sortCol = null; st.sortDir = 1; } }
    else { st.sortCol = i; st.sortDir = 1; }
    renderTable(d.sort);
  }
  else if (d.showmore) { state[d.showmore].limit += PAGE * 5; renderTable(d.showmore); }
  else if (d.showall) { state[d.showall].limit = Infinity; renderTable(d.showall); }
  else if (d.level) { logState.level = d.level; logState.limit = LOGPAGE; document.querySelectorAll('#loglevel button').forEach(x => x.classList.toggle('on', x === b)); renderLog(); }
  else if (b.id === 'logcopy') { const r = logRows(); copyText(r.map(x => `${x[0]} ${x[1]} ${x[2]}`).join('\n'), `${fmt(r.length)} log lines copied`); }
  else if (b.id === 'logshowall') { logState.limit = Infinity; renderLog(); }
});
let timer;
document.addEventListener('input', e => {
  const t = e.target;
  clearTimeout(timer);
  timer = setTimeout(() => {
    if (t.dataset.filter) { state[t.dataset.filter].filter = t.value; state[t.dataset.filter].limit = PAGE; renderTable(t.dataset.filter); }
    else if (t.id === 'logfilter') { logState.filter = t.value; logState.limit = LOGPAGE; renderLog(); }
  }, 120);
});

// Navigation: the clicked link is active at once and its section flashes, so the jump is
// visible also for short sections (e.g. with 0 rows). While scrolling, the active link is
// the last section whose top has passed the top of the window.
const links = [...document.querySelectorAll('.nav a')];
const targets = links.map(a => document.getElementById(a.getAttribute('href').slice(1))).filter(Boolean);
let lockUntil = 0;
const setActive = id => links.forEach(a => a.classList.toggle('active', a.getAttribute('href') === '#' + id));
function spy() {
  if (Date.now() < lockUntil || !targets.length) return;
  let cur = targets[0];
  for (const t of targets) if (t.getBoundingClientRect().top <= 120) cur = t;
  setActive(cur.id);
}
window.addEventListener('scroll', () => requestAnimationFrame(spy), {passive: true});
document.getElementById('side').addEventListener('click', e => {
  const a = e.target.closest('.nav a');
  if (!a) return;
  const el = document.getElementById(a.getAttribute('href').slice(1));
  if (!el) return;
  setActive(el.id);
  lockUntil = Date.now() + 1000;  // Keep the clicked link active while the page scrolls there
  el.classList.remove('flash'); void el.offsetWidth; el.classList.add('flash');
});
spy();
})();
</script>
</body>
</html>
"""


if __name__ == '__main__':
    main()
