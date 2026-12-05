"""
FILESCANNER
"""
import datetime as dt
import fnmatch
import logging
import os
import pathlib
import re
from pathlib import Path

import pandas as pd
from numpy import arange

try:
    # For CLI
    from ..filetypereader.funcs import filedate_length
except ImportError:
    # For local machine
    from filetypereader.funcs import filedate_length

# Time zone of the file modification times (column 'filemtime', and the filedate of filetypes
# with 'filetype_dateparser: false'): fixed UTC+1 (CET, never summer time), the same convention
# as the timestamps of all data files (data_timestamp_timezone_offset_to_utc_hours: 1). Fixed, so
# that a run on gl-calcs gives the same times as a run on Windows, whatever time zone the server
# uses, and no time zone database is needed. (Before: Europe/Zurich, i.e. CEST in summer.)
MTIME_TZ = dt.timezone(dt.timedelta(hours=1))

# Folder names that give the filedate for 'filetype_dateparser: get_from_filepath', '.../YYYY/MM/file'
PATTERN_MONTH = re.compile('^(0[1-9]|1[012])$')
PATTERN_YEAR = re.compile('^(19[0-9][0-9]|20[0-9][0-9])$')


class FileScanner:
    """
    Find files in folders and subfolders
    """

    class_id = "[FILESCANNER]"

    # Columns of the results (reports 1-0 to 1-3), in this order
    columns = ['filename', 'site', 'filegroup',
               'config_filetype', 'filedate', 'filepath', 'filesize',
               'db_bucket', 'filemtime',
               'id',
               'data_version', 'special_format', 'no_filetype_reason']

    # Modification time in seconds since 1970 (UTC), only used to sort for 'newestfiles'
    _mtime_col = '_mtime_s'

    # Filename identifiers of special formats
    special_formats = [
        '-ICOSSEQ-',
        '-ALTERNATING-'
    ]

    # Files with these extensions are skipped. Lowercase, compared with the lowercase
    # extension of the file, so '.PNG' and '.png' are both skipped (on Windows and Linux).
    ignored_extensions = {
        '.png', '.dll', '.log', '.exe', '.metadata', '.eddypro',
        '.settings', '.settingsold', '.jpg', '.jpeg', '.gif'
    }

    # Files with these extensions are skipped, unless their name matches (ignoring case)
    # the 'filetype_id' of a filetype, e.g. 'CH-DAV_CR1000_T1_35m_*.csv.gz' of filetypes
    # with 'filetype_gzip: true'. Other '.gz' files (e.g. compressed EddyPro raw data
    # archives) are not listed as files without filetype.
    ignored_extensions_without_filetype = {'.gz'}

    # Files with names that match these patterns are skipped (case-sensitive)
    ignored_strings = [
        '*binned*', 'stats_agg_BICO-*'
    ]

    def __init__(
            self,
            site: str,
            datatype: str,
            filegroup: str,
            conf_filetypes: dict,
            logger: logging.Logger,
            dir_src: pathlib.Path,
            filelimit: int = 0,
            newestfiles: int = 3,
            testupload: bool = False
    ):
        self.dir_src = dir_src
        self.site = site
        self.datatype = datatype
        self.filegroup = filegroup
        self.conf_filetypes = conf_filetypes
        self.filelimit = filelimit if filelimit > 0 else None
        self.newestfiles = newestfiles if newestfiles >= 0 else 0
        self.testupload = testupload
        self.logger = logger

        # Destination bucket in database
        # v0.2.0: Target bucket is now determined from site
        # and datatype instead of from filetypeconf.
        # During test uploads, data are uploaded to 'a' bucket.
        self.db_bucket = f"{self.site}_{self.datatype}" if not self.testupload else 'a'

        # Counts for the run summary
        self.n_ignored = 0  # Files skipped because of ignored_extensions or ignored_strings
        self.skipped = []  # (path, reason) of these files (report 1-3)
        self.n_found = 0  # Files found before 'newestfiles' was applied
        self.unreadable = []  # (path, error) for folders and files that could not be read

        # Filetypes in the order they are checked, with 'filetype_id' and 'filetype_dateparser'
        # as lists. Done once here instead of for every file and filetype.
        self._filetypes = [(filetype, self._as_list_of_ids(filetypeconf['filetype_id']),
                            self._dateparsers(filetypeconf['filetype_dateparser']), filetypeconf)
                           for filetype, filetypeconf in self.conf_filetypes.items()]

        # All filetype_id patterns in lowercase, to check '.gz' files (see ignored_extensions_without_filetype)
        self._all_filetype_ids_lower = [_id.lower() for _, ids, _, _ in self._filetypes for _id in ids]

        self.filescanner_df = pd.DataFrame(columns=self.columns, dtype=object)  # Filled by run()

    @staticmethod
    def _as_list_of_ids(filetype_id) -> list:
        """'filetype_id' is one pattern or a list of patterns"""
        return filetype_id if isinstance(filetype_id, list) else filetype_id.split()

    @staticmethod
    def _dateparsers(dateparser) -> list:
        """(format, length) for 'filetype_dateparser', one format (or false, or 'get_from_filepath') or a list

        length: number of characters at the start of the filename that the format parses
        (see filedate_length), None for false and 'get_from_filepath'.
        """
        dateparsers = dateparser if isinstance(dateparser, list) else [dateparser]
        return [(p, filedate_length(p) if p and p != 'get_from_filepath' else None) for p in dateparsers]

    def _build_df(self, rows: list) -> pd.DataFrame:
        """Results table from the found files, all columns with dtype object, keys missing in a row are NaN"""
        return pd.DataFrame(rows, columns=self.columns + [self._mtime_col], dtype=object)

    def get_results(self) -> pd.DataFrame:
        return self.filescanner_df

    def _detect_filetype(self, newfile: dict, mtime: dt.datetime) -> dict:
        """Assign filetype to found file

        The first filetype (in the order of conf_filetypes) whose 'filetype_id' matches the
        filename, whose 'filetype_dateparser' gives a filedate and whose valid date range
        contains this filedate is used. *mtime* is the filedate of filetypes with
        'filetype_dateparser: false'.
        """
        newfile['filedate'] = newfile['config_filetype'] = \
            newfile['db_bucket'] = newfile['id'] = '-not-defined-'
        reasons = []  # Why filetypes whose 'filetype_id' matches the name were not used

        for filetype, filetype_ids, dateparsers, filetypeconf in self._filetypes:

            # Check if filename matches with one of the search patterns. Case-sensitive on
            # Windows and Linux: fnmatch.fnmatch() ignores case on Windows only, so a file
            # 'X.DAT' would match the pattern '*.dat' on Windows, but not on gl-calcs.
            matched_id = next((_id for _id in filetype_ids
                               if fnmatch.fnmatchcase(newfile['filename'], _id)), None)
            if matched_id is None:
                continue

            # Check: Level-0 fluxes must be in a subfolder that is named 'Level-0',
            # otherwise continue with next filetype. Basically, this allows Level-0
            # flux data to be uploaded.
            if filetypeconf['filegroup'] == '20_ec_fluxes' \
                    and filetypeconf['data_version'] == 'eddypro_level-0' \
                    and not 'Level-0' in str(newfile['filepath'].parent):
                reasons.append(f"{filetype}: not in a 'Level-0' folder")
                continue

            filedate = self._parse_filedate(newfile=newfile, dateparsers=dateparsers, mtime=mtime)

            # Continue with next filetype if no filedate could be parsed
            if not filedate:
                reasons.append(f"{filetype}: no filedate from {', '.join(str(p) for p, _ in dateparsers)}")
                continue

            # Check date: file must be within defined date range for this filetype
            if filetypeconf['filetype_valid_from'] <= filedate <= filetypeconf['filetype_valid_to']:
                # File passed all checks
                newfile['filedate'] = filedate
                newfile['config_filetype'] = filetype
                newfile['db_bucket'] = self.db_bucket
                newfile['id'] = matched_id
                newfile['data_version'] = filetypeconf['data_version']
                newfile['special_format'] = self._detect_special_format(filetype=filetype)
                newfile['no_filetype_reason'] = ''
                return newfile
            reasons.append(f"{filetype}: filedate {filedate:%Y-%m-%d %H:%M} outside "
                           f"{filetypeconf['filetype_valid_from']:%Y-%m-%d %H:%M} .. "
                           f"{filetypeconf['filetype_valid_to']:%Y-%m-%d %H:%M}")

        # Reports 1-0/1-2: no filetype at all, or filetypes that do not fit this file
        newfile['no_filetype_reason'] = '; '.join(reasons) if reasons else 'no filetype_id matches the name'
        return newfile

    @staticmethod
    def _parse_filedate(newfile: dict, dateparsers: list, mtime: dt.datetime):
        """Filedate from the filename, the folder names or the file modification time

        Several formats can be given, the first one that works is used. Returns None if
        no format works. *dateparsers* is a list of (format, length), see _dateparsers.
        """
        filedate = None
        for dateparser, length in dateparsers:
            if not dateparser:
                # 'filetype_dateparser: false': the datetime is not given in the filename
                # (e.g. EddyPro full output files), the file modification time is used instead.
                # No break, a format later in the list can still give the filedate.
                filedate = mtime

            elif dateparser == 'get_from_filepath':
                # The filedate is given by the folders '.../YYYY/MM/file'
                parents = newfile['filepath'].parents
                if len(parents) < 2:
                    continue
                maybe_month = parents[0].name
                maybe_year = parents[1].name
                if PATTERN_MONTH.match(maybe_month) and PATTERN_YEAR.match(maybe_year):
                    filedate = dt.datetime(int(maybe_year), int(maybe_month), 1, 0, 0)
                    break

            else:
                # The format is parsed from the start of the filename, only the part that the
                # format describes: 'length' characters, e.g. 20 for 'Davos10Min-%Y%m%d-'.
                # The filename can go on after it (strptime has no wildcards), e.g. with a
                # number: 'Davos10Min-20231201-0001.dat'. A format can also cover the whole
                # filename, e.g. 'CH-DAV_iDL_H1_0_1_TBL1_%Y_%m_%d_%H%M.dat'.
                # Before, the part was len(format) + 2 characters, which was right only for
                # formats with exactly one %Y (issue #30).
                try:
                    filedate = dt.datetime.strptime(newfile['filename'][:length], dateparser)
                    break
                except ValueError:
                    continue
        return filedate

    def _detect_special_format(self, filetype: str):
        """Special format (e.g. '-ICOSSEQ-') given in the name of the filetype, or False"""
        for sf in self.special_formats:
            if sf in filetype:
                return sf
        return False

    def _ignore_reason(self, filename: str):
        """Why a file is skipped because of its extension or name, None if it is not skipped"""
        suffix = Path(filename).suffix.lower()
        if suffix in self.ignored_extensions:
            return f"extension {suffix} (ignored_extensions)"
        # Case is ignored here, so that e.g. 'X.CSV.GZ' (pattern '*.csv.gz') is not skipped
        # but listed as a file without filetype in report 1-2
        if suffix in self.ignored_extensions_without_filetype:
            filename_lower = filename.lower()
            if not any(fnmatch.fnmatchcase(filename_lower, _id) for _id in self._all_filetype_ids_lower):
                return f"extension {suffix} and no filetype_id matches the name"
        pattern = next((p for p in self.ignored_strings if fnmatch.fnmatchcase(filename, p)), None)
        return f"name matches {pattern} (ignored_strings)" if pattern else None

    def _walk(self, folder: str):
        """Yield (folder, files) for a folder and all its subfolders, like os.walk(), sorted

        The order of os.walk() depends on the file system (e.g. NTFS on Windows, CIFS or
        NFS on gl-calcs). Folders and files are sorted by name, so that 'filelimit' and
        files with the same modification time select the same files on Windows and Linux.
        Files are os.DirEntry objects: on Windows, DirEntry.stat() needs no extra call to
        the file system (one less network round trip per file on a network share), on
        Linux it is one stat call, the same as Path.stat(). Links to folders are not
        followed (same as os.walk()). A folder that cannot be listed is remembered in
        self.unreadable.
        """
        try:
            with os.scandir(folder) as it:
                entries = list(it)
        except OSError as e:
            # E.g. no permission for the cron user
            self._add_unreadable(path=folder, error=e)
            return

        dirs, files = [], []
        for entry in entries:
            try:
                is_dir = entry.is_dir()
            except OSError:
                is_dir = False
            (dirs if is_dir else files).append(entry)

        yield folder, sorted(files, key=lambda e: e.name)

        for entry in sorted(dirs, key=lambda e: e.name):
            try:
                is_symlink = entry.is_symlink()
            except OSError:
                is_symlink = False
            if not is_symlink:
                yield from self._walk(os.path.join(folder, entry.name))

    def _add_unreadable(self, path, error: OSError) -> None:
        """Remember a folder or file that could not be read, the run ends with exit code 2"""
        _error = f"{type(error).__name__}: {error.strerror or error}"
        self.unreadable.append((str(path), _error))
        if len(self.unreadable) <= 10:
            self.logger.warning(f"Cannot read {path}, not scanned ({_error})")
        else:
            self.logger.debug(f"Cannot read {path}, not scanned ({_error})")

    def _scan(self) -> list:
        """Walk the source folder, return one dict per found file (not ignored, readable)

        With 'filelimit', the walk stops when that many files were found.
        """
        rows = []
        for root, files in self._walk(str(self.dir_src)):
            root = Path(root)
            for entry in files:
                filename = entry.name

                reason = self._ignore_reason(filename=filename)
                if reason:
                    self.n_ignored += 1
                    self.skipped.append((str(root / filename), reason))
                    continue

                filepath = root / filename
                try:
                    _stat = entry.stat()
                except OSError as e:
                    # E.g. a broken link or no permission
                    self._add_unreadable(path=filepath, error=e)
                    continue

                mtime_s, mtime = self._mtime(st_mtime_ns=_stat.st_mtime_ns)
                newfile = dict(site=self.site,
                               filegroup=self.filegroup,
                               filename=filename,
                               filepath=filepath,
                               filesize=_stat.st_size,
                               filemtime=mtime.strftime('%Y-%m-%d %H:%M:%S'))
                newfile[self._mtime_col] = mtime_s
                newfile = self._detect_filetype(newfile=newfile, mtime=mtime)
                rows.append(newfile)
                self.logger.debug(f"Found file #{len(rows)}: {newfile['filepath']}  "
                                  f"(size {newfile['filesize']} B, mtime {newfile['filemtime']})  "
                                  f"-> {newfile['config_filetype']}")

                if self.filelimit and len(rows) >= self.filelimit:
                    return rows
        return rows

    def run(self):
        rows = self._scan()

        # All keys of the found files must be columns of the results table (checked once)
        unknown_keys = set().union(*rows) - set(self.columns + [self._mtime_col])
        if unknown_keys:
            raise Warning(f"Not all required keys were found in filescanner dataframe: {sorted(unknown_keys)}")
        self.filescanner_df = self._build_df(rows=rows)

        self.n_found = len(self.filescanner_df)
        self.logger.debug(f"Found {self.n_found} files in {self.dir_src} "
                          f"({self.n_ignored} skipped because of their extension or name).")

        # Filedate needs to be datetime, strings converted to NaT
        self.filescanner_df['filedate'] = pd.to_datetime(self.filescanner_df['filedate'], errors='coerce',
                                                         format='%Y-%m-%d %H:%M:%S')

        # Keep newest files
        if self.newestfiles > 0:
            # Changed in v0.9.0: 10 newest files detected by modification time instead of filedate
            # Files with the same modification time (to the second, common after copying many
            # files) are sorted by name and path, so the same files are kept on Windows and Linux.
            # Sorted by the time in seconds since 1970, not by the text in 'filemtime', which
            # repeats in the hour when daylight saving time ends.
            self.filescanner_df = self.filescanner_df.sort_values(
                by=[self._mtime_col, 'filename', 'filepath'], ascending=[False, True, True],
                kind='stable', key=self._sort_key)
            self.filescanner_df = self.filescanner_df.head(self.newestfiles)
            self.logger.debug(f"Keeping the {self.newestfiles} newest of {self.n_found} files "
                              f"(by file modification time, all files count, also files without filetype).")

        # Sort by filename, files with the same name in different folders by path
        self.filescanner_df = self.filescanner_df.sort_values(
            by=['filename', 'filepath'], kind='stable', key=self._sort_key)
        self.filescanner_df = self.filescanner_df.drop(columns=self._mtime_col)

        # Reset index, starting at 1
        self.filescanner_df.index = arange(1, len(self.filescanner_df) + 1)

    @classmethod
    def _sort_key(cls, col: pd.Series) -> pd.Series:
        """Sort as text, paths with '/' as separator, so that the order is the same on Windows and Linux"""
        if col.name == cls._mtime_col:
            return col.astype('int64')
        return col.astype(str).str.replace('\\', '/', regex=False)

    @staticmethod
    def _mtime(st_mtime_ns: int) -> tuple[int, dt.datetime]:
        """File modification time: seconds since 1970 (UTC), and the time in MTIME_TZ without time zone

        Whole seconds (rounded down), like the text in column 'filemtime'.
        """
        mtime_s = st_mtime_ns // 1_000_000_000
        mtime = dt.datetime.fromtimestamp(mtime_s, tz=MTIME_TZ).replace(tzinfo=None)
        return mtime_s, mtime
