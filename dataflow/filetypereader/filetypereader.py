import _csv
import re
import warnings
from logging import Logger

import pandas as pd

pd.set_option('display.width', 1000)
pd.set_option('display.max_columns', 15)
pd.set_option('display.max_rows', 30)

# Pattern of the ParserWarning that pandas emits for each line it skips (on_bad_lines='warn'),
# e.g. too many fields or broken quotes; the c engine can put several lines in one warning
_SKIPPED_LINE = re.compile(r'Skipping line (\d+)')


def _many(n: int, total: int) -> bool:
    """True if n of total rows is enough for a console warning: at least 100 rows or 5%"""
    return n >= 100 or (total > 0 and n / total >= 0.05)


class FileTypeReader:
    """Read file and its variables according to a specified filetype"""

    def __init__(self,
                 filepath: str,
                 filetype: str,
                 filetypeconf: dict,
                 nrows=None,
                 logger: Logger = None):
        """

        :param filepath:
        :param filetype:
        :param filetypeconf:
        :param nrows:
        :param logger:

        """
        self.filepath = filepath
        self.filetype = filetype
        self.logger = logger

        self.data_df = pd.DataFrame()
        self.df_list = pd.DataFrame()
        self.missed_ids = None

        # Settings for .read_csv

        # Translate for use in .read_csv, e.g. false (in yaml files) to None
        self.nrows = nrows
        self.compression = 'gzip' if filetypeconf['filetype_gzip'] else None
        self.skiprows = None if not filetypeconf['data_skiprows'] else filetypeconf['data_skiprows']
        self.header = None if not filetypeconf['data_headerrows'] else filetypeconf['data_headerrows']

        # If no header (no vars and no units), get column names from filetype configuration instead
        self.names = [key for key in filetypeconf['data_vars'].keys()] if not self.header else None

        # pandas index_col accepts None, but also 0 which is interpreted by Python as False.
        # This causes problems when dealing with different files that use sometimes
        # None, sometimes 0. To be specific that index_col is not used, the value
        # -9999 is set in the yaml file.
        self.timestamp_col \
            = None if filetypeconf['data_timestamp_column'] == -9999 else filetypeconf['data_timestamp_column']
        self.timestamp_format = filetypeconf['data_timestamp_format']
        self.na_values = filetypeconf['data_na_values']
        self.delimiter = filetypeconf['data_delimiter']
        self.build_timestamp = filetypeconf['data_build_timestamp']
        self.data_encoding = filetypeconf['data_encoding']

        self.filetypeconf = filetypeconf

        self.data_df = None

        # Rows lost while reading (see get_read_stats)
        self.read_stats = dict(engine=None, rows_read=0, bad_lines_skipped=0,
                               timestamp_missing=0, timestamp_invalid=0)

        self._read()

    def _read(self):
        self.data_df = self._readfile()

        if self.data_df.empty:
            return

        self.data_df = self._add_timestamp()

    def _add_timestamp(self) -> pd.DataFrame:

        df = self.data_df.copy()

        timestamp_col = None
        # Name of timestamp column from provided name
        if isinstance(self.timestamp_col, str):
            timestamp_col = self.timestamp_col
        # Get name of timestamp column by index
        elif isinstance(self.timestamp_col, int):
            timestamp_col = df.columns[self.timestamp_col]

        # Timestamp from single column
        if timestamp_col:
            raw = df[timestamp_col]
            df[timestamp_col] = pd.to_datetime(raw, format=self.timestamp_format, errors='coerce')
            # Rows without a valid timestamp are kept here and removed later (DataFlow._process_file)
            self._count_timestamps(missing=raw.isnull(), invalid=df[timestamp_col].isnull() & raw.notnull(),
                                   examples=raw)
            df = df.set_index(timestamp_col, inplace=False)

        # Timestamp from multiple columns
        elif self.build_timestamp:
            df = self._build_timestamp(df=self.data_df.copy())

        df.index.name = 'TIMESTAMP'
        return df

    def get_data(self):
        return self.data_df

    def get_read_stats(self) -> dict:
        """Counts of the last read: engine used, rows read, lines skipped by pandas (e.g. too
        many fields, broken quotes), rows with a missing or invalid (unparseable) timestamp"""
        return self.read_stats

    def _log(self, level: str, msg: str) -> None:
        """Log if a logger was given (the reader can also be used without logger)"""
        if self.logger:
            getattr(self.logger, level)(msg)

    def _count_timestamps(self, missing: pd.Series, invalid: pd.Series, examples: pd.DataFrame | pd.Series):
        """Count and log rows without timestamp (empty date info, e.g. blank lines) and rows with
        date info that cannot be converted to a timestamp (e.g. MONTH=13, garbled lines)

        Only for information: an error while counting is logged and does not stop reading.
        """
        try:
            n_missing, n_invalid = int(missing.to_numpy().sum()), int(invalid.to_numpy().sum())
            self.read_stats['timestamp_missing'] += n_missing
            self.read_stats['timestamp_invalid'] += n_invalid
            total = self.read_stats['rows_read']
            if n_missing:
                self._log('debug', f"File {self.filepath}: {n_missing} of {total} rows have no timestamp "
                                   f"(empty date/time columns).")
            if n_invalid:
                first = examples[invalid.to_numpy()].head(3)
                first = first.to_dict('records') if isinstance(first, pd.DataFrame) else first.tolist()
                self._log('debug', f"File {self.filepath}: {n_invalid} of {total} rows have an invalid "
                                   f"timestamp and are not used, first values: {first}")
                if _many(n_invalid, total):
                    self._log('warning', f"{n_invalid} of {total} rows have an invalid timestamp and are "
                                         f"not used (details in log file).")
        except Exception as e:
            self._log('debug', f"File {self.filepath}: could not count rows without timestamp "
                               f"({type(e).__name__}: {e}).")

    def _read_csv(self, args: dict, final: bool = True) -> tuple[pd.DataFrame, list, list]:
        """pd.read_csv that records the warnings of pandas instead of printing them to stderr

        Returns the data, the numbers of the lines pandas skipped (e.g. too many fields,
        on_bad_lines='warn') and the other warning messages. With final=True, the counts are
        stored in read_stats and logged.
        """
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always', category=pd.errors.ParserWarning)
            df = pd.read_csv(**args)
        skipped, other = [], []
        for w in caught:
            msg = str(w.message)
            lines = _SKIPPED_LINE.findall(msg) if issubclass(w.category, pd.errors.ParserWarning) else []
            if lines:
                skipped += lines
            else:
                other.append(f"{w.category.__name__}: {msg.strip()[:300]}")
        if final:
            self._log_read(engine=args['engine'], df=df, skipped=skipped, other=other)
        return df, skipped, other

    def _log_read(self, engine: str, df: pd.DataFrame, skipped: list, other: list) -> None:
        """Store and log what happened while reading"""
        self.read_stats['engine'] = engine
        self.read_stats['rows_read'] = len(df.index)
        self.read_stats['bad_lines_skipped'] = len(skipped)
        self._log('debug', f"File {self.filepath}: read {len(df.index)} rows with the {engine} engine.")
        for msg in other:
            self._log('debug', f"File {self.filepath}: pandas {msg}")
        if skipped:
            total = len(df.index) + len(skipped)
            self._log('debug', f"File {self.filepath}: skipped {len(skipped)} of {total} lines that could not "
                               f"be parsed (e.g. too many fields or broken quotes), lines (1-based): "
                               f"{', '.join(skipped[:20])}{' ...' if len(skipped) > 20 else ''}")
            if _many(len(skipped), total):
                self._log('warning', f"Skipped {len(skipped)} of {total} lines that could not be parsed "
                                     f"(details in log file).")

    def _c_result_doubtful(self, df: pd.DataFrame, skipped: list, other: list) -> str:
        """Reason why the result of the c engine might differ from the python engine, or ''

        Both engines give the same data for regular files. They differ for broken files: the
        python engine skips lines with broken quotes (e.g. two lines written into one), the c
        engine keeps them with the delimiter or quotes inside a value, or with values that span
        lines, and with a broken header/data length it can return whole columns as NaN (with a
        warning). Such files are read again with the python engine, so their data stay the same
        as before.
        """
        if skipped or other:
            return f"{len(skipped) + len(other)} pandas warnings"
        delim = r'\s' if self.delimiter == r'\s+' else re.escape(str(self.delimiter))
        broken = re.compile(f'["\\r\\n]|{delim}')
        for i in range(df.shape[1]):  # By position, column names can be duplicates
            col = df.iloc[:, i]
            if pd.api.types.is_numeric_dtype(col):
                continue
            for v in col.dropna().unique():
                if isinstance(v, str) and broken.search(v):
                    return f"value {v[:40]!r} in column {df.columns[i]}"
        return ''

    def _readfile(self):
        """Read data file, timestamp is created later.

        The c engine of pd.read_csv is tried first because it is several times faster than
        the python engine. For regular files it gives the same data (values, dtypes). If the
        c engine cannot read the file or the file looks broken (_c_result_doubtful), it is read
        with the python engine and its fallbacks, as before.
        """
        args = dict(filepath_or_buffer=self.filepath,
                    skiprows=self.skiprows,
                    header=self.header,
                    na_values=self.na_values,
                    encoding=self.data_encoding,
                    delimiter=self.delimiter,
                    index_col=None,
                    engine='c',
                    # Infer dtypes from the whole column (like the python engine), not per chunk,
                    # otherwise columns can end up with mixed types in large files
                    low_memory=False,
                    nrows=self.nrows,
                    compression=self.compression,
                    on_bad_lines='warn',
                    names=self.names,
                    skip_blank_lines=False,
                    # date_format=self.date_format,
                    # index_col=['TIMESTAMP_END'],
                    # parse_dates=self.parse_dates,  # deprecated in pandas
                    # keep_date_col=self.keep_date_col,  # deprecated in pandas
                    # date_parser=self.date_format,  # deprecated in pandas
                    # mangle_dupe_cols=self.mangle_dupe_cols,  # deprecated in pandas
                    )

        # The c engine supports only single-character delimiters and '\s+' (no other regex)
        if len(str(self.delimiter)) == 1 or self.delimiter == r'\s+':
            try:
                df, skipped, other = self._read_csv(args, final=False)
            except UnicodeDecodeError as e:
                # Also a ValueError, but the python engine would fail the same way
                raise ValueError(f"cannot decode the file with data_encoding '{self.data_encoding}': {e}") from e
            except (ValueError, _csv.Error, OverflowError) as e:
                # Includes EmptyDataError and ParserError (e.g. quotes that are never closed)
                self._log('debug', f"File {self.filepath}: c engine failed ({type(e).__name__}: "
                                   f"{str(e).strip()[:200]}), reading with the python engine.")
            else:
                doubt = self._c_result_doubtful(df=df, skipped=skipped, other=other)
                if not doubt:
                    self._log_read(engine='c', df=df, skipped=skipped, other=other)
                    return df
                self._log('debug', f"File {self.filepath}: c engine result not used ({doubt}), "
                                   f"reading with the python engine.")

        return self._readfile_python(args=args)

    def _readfile_python(self, args: dict) -> pd.DataFrame:
        """Read data file with the python engine and its fallbacks"""
        args = dict(args)
        args['engine'] = 'python'
        args.pop('low_memory', None)  # Not supported by the python engine
        try:
            # todo read header separately like in diive
            df, _, _ = self._read_csv(args)
        except pd.errors.EmptyDataError:
            # EmptyDataError occurs when the file is completely empty.
            # Normally, files with file size zero are filtered out before
            # .read_csv(), however, in case a file is  compressed using gzip,
            # the file size of completely empty files is > 0 when gzipped.
            # This means it is possible that a gzip file with size > 0 arrives
            # here but then cannot be read due because the uncompressed file size
            # is zero. Example: file CH-CHA_iDL_BOX1_1min_20160319-0345.csv.gz
            # has file size 59 Bytes, but is completely empty when unzipped.
            self._log('debug', f"File {self.filepath} contains no data (EmptyDataError).")
            df = pd.DataFrame()
        except UnicodeDecodeError as e:
            # Also a ValueError, must not take the retry below
            raise ValueError(f"cannot decode the file with data_encoding '{self.data_encoding}': {e}") from e
        except ValueError as e:
            # Found to occur when the first row is empty and the
            # second row has errors (e.g., too many columns), in files
            # without header row (column names from config).
            # Observed in file logger2013010423.a59 (CH-DAV) with an older
            # pandas version (pandas 3 skips such a row with a warning).
            # 'names' arg cannot be used if the second row
            # has more columns than defined in config, therefore
            # the row has to be skipped. The first row (empty) alone
            # is not the problem since this is handled by
            # 'skip_blank_lines=True'. However, if the second row
            # has errors then BOTH rows need to be skipped, in
            # addition to the configured data_skiprows.
            # Files with header rows are not retried: skipping their
            # first two rows would skip the header.
            if self.names is None:
                raise
            skiprows = self.skiprows if self.skiprows is not None else []
            skiprows = list(range(skiprows)) if isinstance(skiprows, int) else list(skiprows)
            args['skiprows'] = sorted(set(skiprows) | {0, 1})
            self._log('warning', f"File {self.filepath}: could not be read as configured "
                                 f"({type(e).__name__}: {str(e).strip()[:200]}), "
                                 f"read again without its first two rows.")
            try:
                df, _, _ = self._read_csv(args)
            except Exception as e2:
                raise ValueError(f"cannot read the file, also not without its first two rows "
                                 f"({type(e2).__name__}: {e2})") from e
        # _csv.Error, e.g. from NUL bytes in the data file: the python engine
        # could not handle these bytes (before Python 3.11), the c engine can.
        # The c engine is tried first (see _readfile), so it is not tried again here.

        return df

    def _build_timestamp(self, df) -> pd.DataFrame:
        """
        Build full datetime timestamp by combining several cols
        """

        # Build from columns by index, column names not available
        if self.build_timestamp == 'YEAR0+MONTH1+DAY2+HOUR3+MINUTE4':
            # pandas recognizes columns with these names as time columns
            cols = ['YEAR', 'MONTH', 'DAY', 'HOUR', 'MINUTE']

            # Remove rows where date info is missing
            _not_possible = df[cols].isnull().any(axis=1)
            df = df[~_not_possible]

            # Invalid dates (e.g. MONTH=13, DAY=32) become NaT, HOUR=24 is the next day 00:00
            df['TIMESTAMP'] = pd.to_datetime(df[cols], errors='coerce')
            self._count_timestamps(missing=_not_possible, invalid=df['TIMESTAMP'].isnull(), examples=df[cols])
            df = df.drop(columns=cols)  # pandas 3 does not accept columns= together with axis=

            # Remove rows where timestamp-building did not work
            locs_emptydate = df['TIMESTAMP'].isnull()
            df = df.loc[~locs_emptydate, :]

            # Set as index
            df = df.set_index('TIMESTAMP', inplace=False)

        # Build from columns by name, column names available
        elif self.build_timestamp == 'YEAR+DOY+TIME':
            cols = ['YEAR', 'DOY', 'TIME']
            raw = df[cols].copy()
            # Garbled lines can make these columns text, then values that are not numbers
            # become NaN and the row is removed (otherwise .astype(int) below fails for the whole file)
            for c in cols:
                if not pd.api.types.is_numeric_dtype(df[c]):  # object or (pandas 3) str dtype
                    df[c] = pd.to_numeric(df[c], errors='coerce')
            is_text = df[cols].isnull().any(axis=1) & ~raw.isnull().any(axis=1)

            # Remove rows where date info is missing (DOY=0 is not a valid day either)
            _not_possible = df[cols].isnull().any(axis=1) | (df['DOY'] == 0)
            df = df[~_not_possible]

            df['_basedate'] = pd.to_datetime(df['YEAR'], format='%Y', errors='coerce')
            df['_doy_timedelta'] = pd.to_timedelta(df['DOY'], unit='D') - pd.Timedelta(days=1)
            df['_time_str'] = df['TIME'].astype(int).astype(str).str.zfill(4)
            df['_time'] = pd.to_datetime(df['_time_str'], format='%H%M', errors='coerce')
            df['_hours'] = df['_time'].dt.hour
            df['_hours'] = pd.to_timedelta(df['_hours'], unit='hours')
            df['_minutes'] = df['_time'].dt.minute
            df['_minutes'] = pd.to_timedelta(df['_minutes'], unit='minutes')

            df['TIMESTAMP'] = df['_basedate']                               + df['_doy_timedelta']                               + df['_hours']                               + df['_minutes']

            dropcols = ['_basedate', '_doy_timedelta', '_hours', '_minutes', '_time', '_time_str']
            df = df.drop(dropcols, axis=1, inplace=False)

            # Invalid: text in the date columns, or no timestamp could be built
            # (e.g. TIME=2400, written for midnight by some logger programs, is not a valid %H%M time)
            invalid = is_text.to_numpy().copy()
            invalid[~_not_possible.to_numpy()] |= df['TIMESTAMP'].isnull().to_numpy()
            invalid = pd.Series(invalid, index=raw.index)
            self._count_timestamps(missing=_not_possible & ~is_text, invalid=invalid, examples=raw)
            locs_emptydate = df['TIMESTAMP'].isnull()
            df = df.loc[~locs_emptydate, :]
            df = df.set_index('TIMESTAMP', inplace=False)

        return df
