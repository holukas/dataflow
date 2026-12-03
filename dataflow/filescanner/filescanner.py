"""
FILESCANNER
"""
import datetime
import datetime as dt
import fnmatch
import logging
import os
import pathlib
import re
import time
from pathlib import Path

import pandas as pd
from numpy import arange


class FileScanner:
    """
    Find files in folders and subfolders
    """

    class_id = "[FILESCANNER]"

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
        self.n_found = 0  # Files found before 'newestfiles' was applied
        self.unreadable = []  # (path, error) for folders and files that could not be read

        # All filetype_id patterns, to check '.gz' files (see ignored_extensions_without_filetype)
        self._all_filetype_ids = []
        for filetypeconf in self.conf_filetypes.values():
            _ids = filetypeconf['filetype_id']
            self._all_filetype_ids += _ids if isinstance(_ids, list) else _ids.split()

        self.filescanner_df = self._init_df()

    def _init_df(self) -> pd.DataFrame:
        return pd.DataFrame(columns=['filename', 'site', 'filegroup',
                                     'config_filetype', 'filedate', 'filepath', 'filesize',
                                     'db_bucket', 'filemtime',
                                     'id',
                                     'data_version', 'special_format'])

    def get_results(self) -> pd.DataFrame:
        return self.filescanner_df

    def _detect_filetype(self, newfile) -> dict:
        """Assign filetype to found file"""
        newfile['filedate'] = newfile['config_filetype'] = \
            newfile['db_bucket'] = newfile['id'] = '-not-defined-'

        # Loop through all available filetypes
        for filetype in self.conf_filetypes.keys():
            filetypeconf = self.conf_filetypes[filetype].copy()

            # Assing filetype:
            # File must match filetype_id (e.g. "meteo*.a*"), filedate format (e.g. "meteo%Y%m%d%H.a%M")
            # and must fall within the defined filetype date range.

            # Check id: check if current file matches filetype_id
            # Needs to be list
            # Multiple ids can be defined in a list
            if not isinstance(filetypeconf['filetype_id'], list):
                filetypeconf['filetype_id'] = filetypeconf['filetype_id'].split()  # Converts to list w/ one element

            # Check if filename matches with one of the search patterns. Case-sensitive on
            # Windows and Linux: fnmatch.fnmatch() ignores case on Windows only, so a file
            # 'X.DAT' would match the pattern '*.dat' on Windows, but not on gl-calcs.
            fnmatch_success = False
            for filetype_id in filetypeconf['filetype_id']:
                if fnmatch.fnmatchcase(newfile['filename'], filetype_id):
                    filetypeconf['filetype_id'] = filetype_id
                    fnmatch_success = True
                    break

            # Continue if match was found
            if fnmatch_success:

                # Check: Level-0 fluxes must be in a subfolder that is named 'Level-0',
                # otherwise continue with next file. Basically, this allows Level-0
                # flux data to be uploaded.
                if filetypeconf['filegroup'] == '20_ec_fluxes' \
                        and filetypeconf['data_version'] == 'eddypro_level-0' \
                        and not 'Level-0' in str(newfile['filepath'].parent):
                    continue

                # If a 'filetype_parser' is given, try to parse datetime from filename
                # Multiple formats can be defined in a list
                # If only one format is given, it will be converted to a list with a
                # single element.
                if not isinstance(filetypeconf['filetype_dateparser'], list):
                    filetypeconf['filetype_dateparser'] = [filetypeconf['filetype_dateparser']]
                    # filetypeconf['filetype_dateparser'] = filetypeconf['filetype_dateparser'].split()

                # Check if file conforms to one of the defined filedate formats
                # Check if filedate can be parsed with one of the patterns
                filedate = None
                for dateparser in filetypeconf['filetype_dateparser']:
                    if dateparser:

                        if dateparser != 'get_from_filepath':
                            try:
                                # Parse the filename for filedate, based on the length of the provided
                                # dateparser string. Necessary to account for incremental numbers
                                # at the end of the filename. This way only part of the filename
                                # is used to check for filedate. Necessary b/c strptime does not
                                # seem to accept wildcards to ignore e.g. the end of the filename
                                # during parsing.
                                #   Example setting where filename is parsed only partly:
                                #       DAV11-RAW 'Davos10Min-%Y%m%d-'
                                #       (ideally this could be parsed with 'Davos10Min-%Y%m%d-*.dat',
                                #       but this is not possible b/c wildcard cannot be used)
                                #   Example where filename is parsed in full, including file extension:
                                #       'CH-DAV_iDL_H1_0_1_TBL1_%Y_%m_%d_%H%M.dat'
                                length = len(dateparser) + 1
                                filedate = dt.datetime.strptime(newfile['filename'][0:length + 1], dateparser)
                                break
                            except ValueError:
                                continue

                        elif dateparser == 'get_from_filepath':
                            # Check if the filepath gives an indication of the filedate
                            try:
                                # Check if the parent folder could be a month 01-12
                                maybe_month = newfile['filepath'].parents[0].name
                                pattern_months = '^(0[1-9]|1[012])$'
                                result_month = re.match(pattern_months, maybe_month)

                                # Check if the parent folder of the parent folder could be a year 1900-2099
                                maybe_year = newfile['filepath'].parents[1].name
                                pattern_years = '^(19[0-9][0-9]|20[0-9][0-9])$'
                                result_year = re.match(pattern_years, maybe_year)

                                if result_month and result_year:
                                    filedate = dt.datetime(int(maybe_year), int(maybe_month), 1, 0, 0)
                                    break
                            except:
                                continue

                    elif not dateparser:
                        # No *dateparser* means that in the filetype settings the setting *filetype_dateparser*
                        # was set to *false*.
                        # In case the datetime is not parsed directly from the filename (e.g. for
                        # EddyPro full output files), the file modification datetime is used instead.
                        filedate = datetime.datetime.strptime(newfile['filemtime'], '%Y-%m-%d %H:%M:%S')

                # Continue with next filetype if no filedate could be parsed
                if not filedate:
                    continue

                # Check date: file must be within defined date range for this filetype
                if (filedate >= filetypeconf['filetype_valid_from']) \
                        & (filedate <= filetypeconf['filetype_valid_to']):
                    # If True, file passed all checks and info is filled into dict
                    newfile['filedate'] = filedate
                    newfile['config_filetype'] = filetype
                    newfile['db_bucket'] = self.db_bucket
                    newfile['id'] = filetypeconf['filetype_id']
                    newfile['data_version'] = filetypeconf['data_version']
                    newfile = self._detect_special_format(newfile=newfile)
                    return newfile

        return newfile

    def _detect_special_format(self, newfile):
        # Detect if file has special format that needs formatting
        for sf in self.special_formats:
            if sf in newfile['config_filetype']:
                newfile['special_format'] = sf
            else:
                newfile['special_format'] = False
        return newfile

        # # Do not continue with empty files
        # if self.filescanner_df.loc[idx, 'filesize'] == 0:
        #     break

        # # Some filetypes have the same filename_id, e.g. meteo*.a*, which means that
        # # the filedate is parsed even though the specific filetype was not defined.
        # # In these cases, set the filedate to -not-defined- if *filetype* is also
        # # -not-defined-.
        # filedate = '-not-defined-' if filetype == '-not-defined-' else filedate

    def _is_ignored(self, filename: str) -> bool:
        """Check if a file is skipped because of its extension or name"""
        suffix = Path(filename).suffix.lower()
        if suffix in self.ignored_extensions:
            return True
        # Case is ignored here, so that e.g. 'X.CSV.GZ' (pattern '*.csv.gz') is not skipped
        # but listed as a file without filetype in report 1-2
        if suffix in self.ignored_extensions_without_filetype \
                and not any(fnmatch.fnmatchcase(filename.lower(), _id.lower()) for _id in self._all_filetype_ids):
            return True
        return any(fnmatch.fnmatchcase(filename, pattern) for pattern in self.ignored_strings)

    def _on_walk_error(self, error: OSError) -> None:
        """Called by os.walk() for a folder it cannot list (e.g. no permission for the cron user)"""
        self._add_unreadable(path=error.filename, error=error)

    def _add_unreadable(self, path, error: OSError) -> None:
        """Remember a folder or file that could not be read, the run ends with exit code 2"""
        _error = f"{type(error).__name__}: {error.strerror or error}"
        self.unreadable.append((str(path), _error))
        if len(self.unreadable) <= 10:
            self.logger.warning(f"Cannot read {path}, not scanned ({_error})")
        else:
            self.logger.debug(f"Cannot read {path}, not scanned ({_error})")

    def run(self):
        filenum = 0

        # The order of os.walk() depends on the file system (e.g. NTFS on Windows, CIFS or
        # NFS on gl-calcs). Folders and files are sorted, so that 'filelimit' and files with
        # the same modification time select the same files on Windows and Linux.
        for root, dirs, files in os.walk(str(self.dir_src), onerror=self._on_walk_error):
            dirs.sort()  # In-place, makes os.walk visit subfolders in sorted order
            root = Path(root)

            for filename in sorted(files):

                if self._is_ignored(filename=filename):
                    self.n_ignored += 1
                    continue

                if self.filelimit and filenum >= self.filelimit:
                    break

                newfile = dict(site=self.site,
                               filegroup=self.filegroup,
                               filename=filename,
                               filepath=root / filename)

                try:
                    _stat = newfile['filepath'].stat()
                except OSError as e:
                    # E.g. a broken link or no permission
                    self._add_unreadable(path=newfile['filepath'], error=e)
                    continue

                filenum += 1
                newfile['filesize'] = _stat.st_size
                newfile['filemtime'] = self._mtime(st_mtime=_stat.st_mtime)
                # Path(newfile['filepath']).stat().st_mtime
                # Path(newfile['filepath']).stat().st_ctime

                newfile = self._detect_filetype(newfile=newfile)
                self.logger.debug(f"Found file #{filenum}: {newfile['filepath']}  "
                                  f"(size {newfile['filesize']} B, mtime {newfile['filemtime']})  "
                                  f"-> {newfile['config_filetype']}")

                # Some filetypes are not allowed for filescanner
                if newfile['config_filetype'] == '-ignored-':
                    self.logger.debug(f"Ignoring file {newfile['filepath']}: its filetype is ignored "
                                      f"(can_be_used_by_filescanner: false)")
                    # ignored_files.append(filename)
                    # continue

                # Check if filescanner df was initialized correctly
                # All keys available for the new file must also be present in the filescanner df
                available_keys = self.filescanner_df.columns.to_list()
                required_keys = list(newfile.keys())
                res = all(ele in available_keys for ele in required_keys)
                if not res:
                    raise Warning("Not all required keys were found in filescanner dataframe.")

                for key in newfile.keys():
                    self.filescanner_df.loc[filenum, key] = newfile[key]

        self.n_found = len(self.filescanner_df)
        self.logger.debug(f"Found {self.n_found} files in {self.dir_src} "
                          f"({self.n_ignored} skipped because of their extension or name).")

        # Filedate needs to be datetime, strings converted to NaT
        self.filescanner_df['filedate'] = pd.to_datetime(self.filescanner_df['filedate'], errors='coerce',
                                                         format='%Y-%m-%d %H:%M:%S')

        # Keep newest files
        if self.newestfiles > 0:
            # Changed in v0.9.0: 10 newest files detected by modification time instead of filedate
            # Files with the same modification time (common after copying many files) are
            # sorted by name and path, so the same files are kept on Windows and Linux.
            self.filescanner_df = self.filescanner_df.sort_values(
                by=['filemtime', 'filename', 'filepath'], ascending=[False, True, True],
                kind='stable', key=self._sort_key)
            # self.filescanner_df \
            #     = self.filescanner_df.sort_values(by='filedate', axis=0, inplace=False, ascending=False)
            self.filescanner_df = self.filescanner_df.head(self.newestfiles)
            self.logger.debug(f"Keeping the {self.newestfiles} newest of {self.n_found} files "
                              f"(by file modification time, all files count, also files without filetype).")

        # Sort by filename, files with the same name in different folders by path
        self.filescanner_df = self.filescanner_df.sort_values(
            by=['filename', 'filepath'], kind='stable', key=self._sort_key)

    @staticmethod
    def _sort_key(col: pd.Series) -> pd.Series:
        """Sort as text, paths with '/' as separator, so that the order is the same on Windows and Linux"""
        return col.astype(str).str.replace('\\', '/', regex=False)

        # Reset index, starting at 1
        # self.filescanner_df=self.filescanner_df.reset_index(drop=True)
        self.filescanner_df.index = arange(1, len(self.filescanner_df) + 1)

    @staticmethod
    def _mtime(st_mtime: float) -> str:
        """File modification time"""
        return time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(st_mtime))
