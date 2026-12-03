import logging
import sys
from pathlib import Path

# Console: short lines, only what is needed to follow a run (INFO and above).
# Log file: everything, including per-file and per-variable details (DEBUG and above).
CONSOLE_LEVEL = logging.INFO
LOGFILE_LEVEL = logging.DEBUG


class ConsoleFormatter(logging.Formatter):
    """Console format: time and message, level name only for warnings and errors

    Plain ASCII only, the console output is also appended to log files by cronjobs
    on the server (no terminal there).
    """

    def __init__(self):
        super().__init__(fmt='%(asctime)s %(message)s', datefmt='%H:%M:%S')

    def format(self, record: logging.LogRecord) -> str:
        if record.levelno >= logging.WARNING:
            record = logging.makeLogRecord(record.__dict__)
            record.msg = f"{record.levelname}: {record.msg}"
        return super().format(record)


def prepare_console_streams() -> None:
    """Make stdout and stderr safe for cron (no terminal)

    - line buffering: under cron stdout is a pipe or file and would be block-buffered,
      so console lines and errors (stderr) would appear out of order in the cron log;
    - UTF-8 with 'backslashreplace': characters such as 'deg C' or 'umol' with
      non-ASCII signs from file headers can not raise encoding errors, also when the
      locale of the cron environment is not UTF-8.
    """
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding='utf-8', errors='backslashreplace', line_buffering=True)
        except (AttributeError, ValueError):
            pass  # Not a regular text stream (e.g. replaced by an IDE or a test runner)


def setup_logger(run_id: str, dir_out_run: Path, name: str):
    logfile_name = f"0-0_{run_id}.log"
    logfile_path = dir_out_run / logfile_name
    logger = create_logger(logfile_path=logfile_path, name=name)
    return logger, logfile_name


def close_logger(logger: logging.Logger) -> None:
    """Close and remove all handlers of a run logger (issue #29)

    The log file stays open until its handler is closed. Without this, the file handles
    pile up when DataFlow runs several times in one process (e.g. local runs).
    """
    for handler in list(logger.handlers):
        handler.close()
        logger.removeHandler(handler)


def create_logger(name: str, logfile_path: Path = None):
    """
    Create named logger that writes to the console and to a log file

    A new logger is only created if name does not exist.

    The console shows INFO and above in a short format, the log file contains
    DEBUG and above with full timestamps and level names.

    Parameters
    ----------
    logfile_path: Path
        Path to the log file to which the log output is saved.
    name:
        Name of the logger, e.g. the run id.

    Returns
    -------
    logger class

    References
    ----------
    https://www.youtube.com/watch?v=jxmzY9soFXg
    https://stackoverflow.com/questions/53129716/how-to-check-if-a-logger-exists
    """

    logger = logging.getLogger(name)

    # Only create new logger if it does not exist already for the respective module,
    # otherwise the log output would be printed x times because a new logger is
    # created everytime the respective module is called.
    # 'logger.handlers' instead of 'hasHandlers()': hasHandlers() also counts handlers
    # of parent loggers, e.g. a root logger configured by another package.
    if not logger.handlers:
        logger.setLevel(logging.DEBUG)
        logger.propagate = False  # Do not pass messages on to the root logger (no duplicates)

        if logfile_path:
            file_handler = logging.FileHandler(logfile_path, encoding='utf-8')
            file_handler.setLevel(LOGFILE_LEVEL)
            file_handler.setFormatter(logging.Formatter('%(asctime)s %(levelname)-7s %(message)s'))
            logger.addHandler(file_handler)

        stream_handler = logging.StreamHandler(stream=sys.stdout)
        stream_handler.setLevel(CONSOLE_LEVEL)
        stream_handler.setFormatter(ConsoleFormatter())
        logger.addHandler(stream_handler)

    return logger
