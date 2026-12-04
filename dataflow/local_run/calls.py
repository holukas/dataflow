import argparse
import sys

from ..common import cli, logger
from ..main import DataFlow, RunError, EXIT_CANNOT_RUN, BATCH_SIZE_DEFAULT


def run_dataflow(**kwargs) -> int:
    """Run dataflow for local/manual runs, returns the exit code (see dataflow.main)"""
    logger.prepare_console_streams()
    kwargs = dict_to_namespace(kwargs)
    try:
        dataflow = DataFlow(site=kwargs.site,
                            datatype=kwargs.datatype,
                            year=kwargs.year,
                            month=kwargs.month,
                            access=kwargs.access,
                            nrows=kwargs.nrows,
                            filegroup=kwargs.filegroup,
                            dirconf=kwargs.dirconf,
                            newestfiles=kwargs.newestfiles,
                            filelimit=kwargs.filelimit,
                            testupload=kwargs.testupload,
                            ingest=kwargs.ingest,
                            batch_size=getattr(kwargs, 'batch_size', BATCH_SIZE_DEFAULT))
    except RunError as e:
        print(f"ERROR: dataflow {kwargs.site} {kwargs.datatype} {kwargs.filegroup} cannot run: {e}",
              file=sys.stderr)
        return EXIT_CANNOT_RUN
    return dataflow.exit_code


def run_dataflow_process(**kwargs) -> None:
    """Target for multiprocessing.Process: the exit code of run_dataflow becomes the
    exit code of the process (Process.exitcode), an uncaught exception gives exitcode 1"""
    sys.exit(run_dataflow(**kwargs))


def dict_to_namespace(kwargs):
    kwargs = argparse.Namespace(**kwargs)  # Convert dict to Namespace
    kwargs = cli.validate_args(kwargs)
    return kwargs
