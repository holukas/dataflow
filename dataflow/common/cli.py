import argparse


def validate_args(args):
    """Check validity of optional args"""

    if not isinstance(args.site, str):
        raise argparse.ArgumentTypeError("SITE must be of type string.")

    if args.datatype not in ['raw', 'processed']:
        raise argparse.ArgumentTypeError("DATATYPE must be 'raw' or 'processed'.")

    if args.access not in ['server', 'mount', 'local']:
        raise argparse.ArgumentTypeError("ACCESS must be 'server', 'mount' or 'local'.")

    if not isinstance(args.filegroup, str):
        raise argparse.ArgumentTypeError("FILEGROUP must be of type string.")

    if not isinstance(args.dirconf, str):
        raise argparse.ArgumentTypeError("DIRCONF must be of type string.")

    return args


def get_args():
    """Get args from CLI input"""
    parser = argparse.ArgumentParser(description="dataflow",
                                     formatter_class=argparse.ArgumentDefaultsHelpFormatter)

    # Positional args
    parser.add_argument('site', type=str,
                        help="Site abbreviation, e.g. ch-dav, ch-lae")
    parser.add_argument('datatype', type=str,
                        help="Data type: 'raw' for raw data, 'processed' for processed data")
    parser.add_argument('access', type=str,
                        help="Access to data via 'server' address (e.g. outside gl-calcs) or "
                             "'mount' path (e.g. on gl-calcs)")
    parser.add_argument('filegroup', type=str,
                        help="Data group, e.g. '10_meteo'")
    parser.add_argument('dirconf', type=str,
                        help="Path to folder with configuration settings")

    parser.add_argument('-y', '--year', type=int,
                        help="Year")
    parser.add_argument('-m', '--month', type=int,
                        help="Month")
    parser.add_argument('-l', '--filelimit', type=int, default=0,
                        help="File limit, 0 corresponds to no limit.")
    parser.add_argument('-n', '--newestfiles', type=int, default=0,
                        help="Consider newest files only, 0 means keep all files, e.g. 3 means keep 3 newest files. "
                             "Is applied after FILELIMIT was considered.")

    parser.add_argument('--dry-run', action='store_true',
                        help="Scan and read all files and write all reports (e.g. 3-2_*_units_missing.csv), "
                             "but write nothing to the database. Does not connect to the database and "
                             "does not need the database settings (dbconf.yaml).")
    parser.add_argument('--test-upload', action='store_true',
                        help="Upload to the test bucket 'a' instead of the bucket of the site "
                             "(<site>_<datatype>).")
    parser.add_argument('--batch-size', type=int, default=50_000,
                        help="Points per write request to the database (uploads only).")

    args = parser.parse_args()
    return args
