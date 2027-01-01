from __future__ import annotations

import functools
import logging
from typing import TYPE_CHECKING, Annotated, List, Optional

if TYPE_CHECKING:
    from typing import NoReturn

from pathlib import Path

import typer
from rich import print
from rich.markup import escape

from hydrusvideodeduplicator.__about__ import __version__
from hydrusvideodeduplicator.client import (
    ClientAPIException,
    FailedHVDClientConnection,
    HVDClient,
    InvalidQuery,
    create_client,
)
from hydrusvideodeduplicator.config import Config
from hydrusvideodeduplicator.db import DedupeDB
from hydrusvideodeduplicator.dedup import HydrusVideoDeduplicator
from hydrusvideodeduplicator.dedup_util import print_and_log
from dotenv import find_dotenv, load_dotenv

import sys

"""
Parameters:
- api_key will be read from env var $HYDRUS_API_KEY or .env file
- api_url will be read from env var $HYDRUS_API_URL or .env file
- to add custom queries, do
  --custom-query="series:twilight" --custom-query="character:edward" ... etc for each query
- threshold is the min % matching to be considered similar. 100% is very very similar.
- verbose turns on logging
- debug turns on logging and sets the logging level to debug
"""

loaded_dotenv = load_dotenv()
config = Config.load_from_env()


def main(
    api_key: Annotated[
        Optional[str],
        typer.Option(help="Hydrus API Key", show_default=False, prompt=False if config.hydrus_api_key else True),
    ] = config.hydrus_api_key,
    api_url: Annotated[Optional[str], typer.Option(help="Hydrus API URL")] = config.hydrus_api_url,
    overwrite: Annotated[Optional[Optional[bool]], typer.Option(hidden=True)] = None,  # deprecated
    query: Annotated[Optional[List[str]], typer.Option(help="Custom Hydrus tag query")] = config.hydrus_query,
    threshold: Annotated[
        Optional[float], typer.Option(help="Similarity threshold for a pair of videos where 100 is identical")
    ] = config.similarity_threshold,
    skip_hashing: Annotated[
        Optional[bool], typer.Option(help="Skip perceptual hashing and just search for duplicates")
    ] = False,
    file_service_key: Annotated[
        Optional[List[str]], typer.Option(help="Local file service key")
    ] = config.hydrus_local_file_service_keys,
    verify_cert: Annotated[
        Optional[str], typer.Option(help="Path to TLS cert. This forces verification.")
    ] = config.requests_ca_bundle,
    clear_search_tree: Annotated[
        Optional[bool], typer.Option(help="Clear the search tree that tracks what files have already been compared.")
    ] = False,
    clear_search_cache: Annotated[
        Optional[bool],
        typer.Option(
            help="Clear the search cache that tracks what files have been compared with a given similarity threshold."
        ),
    ] = False,
    failed_page_name: Annotated[
        Optional[str], typer.Option(help="The name of the Hydrus page to add failed files to.")
    ] = config.failed_page_name,
    job_count: Annotated[
        Optional[int],
        typer.Option(help="Number of CPU threads to use for perceptual hashing. Default is all but one core."),
    ] = config.job_count,
    dedup_database_dir: Annotated[
        Optional[Path], typer.Option(help="The directory to store the database used for dedupe.")
    ] = config.dedupe_database_dir,
    verbose: Annotated[Optional[bool], typer.Option(help="Verbose logging")] = False,
    debug: Annotated[Optional[bool], typer.Option(hidden=True)] = False,
    gui: Annotated[  # This gui arg is unused, it's only here to show on --help. See run_main() for more info.
        Optional[bool], typer.Option(help="Launch the GUI. This ignores all other CLI arguments.")
    ] = config.hvd_gui,
):
    # Fix mypy errors from optional parameters
    assert threshold is not None and skip_hashing is not None and job_count is not None

    # CLI debug parameter sets log level to info or debug
    loglevel = logging.INFO
    if debug:
        loglevel = logging.DEBUG
        verbose = True

    logging.basicConfig(format=" %(asctime)s - %(name)s: %(message)s", datefmt="%H:%M:%S", level=loglevel)
    logger = logging.getLogger("main")
    logger.debug("Starting Hydrus Video Deduplicator.")

    def exit_from_failure() -> NoReturn:
        print_and_log(logger, "Exiting due to failure...")
        raise typer.Exit(code=1)

    # Verbose sets whether logs are shown to the user at all.
    # Logs are separate from printing in this program.
    if not verbose:
        logging.disable()

    DedupeDB.set_db_dir(dedup_database_dir)

    # Print a warning if the deprecated overwrite option is set
    if overwrite is not None:
        pretty_overwrite = "--" + ("" if overwrite is True else "no-") + "overwrite"
        print_and_log(
            logger,
            f"WARNING: '{pretty_overwrite}' option was deprecated and does nothing as of 0.7.0. Remove it from your args.",  # noqa: E501
        )

    # CLI overwrites env vars with no default value
    if not api_key:
        api_key = config.hydrus_api_key

    # Check for necessary variables
    if not api_key:
        print_and_log(logger, "Hydrus API key is not set. Please set with '--api-key'.")
        exit_from_failure()
    # This should not happen because there's a default val in config.py
    if not api_url:
        print_and_log(logger, "Hydrus API URL is not set. Please set with '--api-url'.")
        exit_from_failure()

    if threshold < 0.0 or threshold > 100.0:
        print_and_log(logger, f"Invalid similarity threshold: {threshold}. Must be between 0 and 100.", logging.ERROR)
        exit_from_failure()

    # Client connection
    print_and_log(logger, f"Connecting to Hydrus at {api_url}")
    try:
        hvdclient = create_client(
            file_service_key,
            api_url,
            api_key,
            verify_cert,
        )
        api_version = hvdclient.get_api_version()
        hydrus_api_version = hvdclient.get_hydrus_api_version()
        print_and_log(logger, f"Dedupe API version: 'v{api_version}'")
        print_and_log(logger, f"Hydrus API version: 'v{hydrus_api_version}'")
        hvdclient.verify_permissions()
    except (FailedHVDClientConnection, ClientAPIException) as exc:
        print_and_log(logger, f"{exc.pretty_msg} \nException: {exc}", logging.FATAL)
        exit_from_failure()

    if debug:
        HVDClient._log.setLevel(logging.DEBUG)

    # Deduplication

    if DedupeDB.does_db_exist():
        print_and_log(logger, f"Found existing database at: '{DedupeDB.get_db_file_path()}'")
        db = DedupeDB.DedupeDb(DedupeDB.get_db_dir(), DedupeDB.get_db_name())
        db.init_connection()
        # Upgrade the database before doing anything.
        db.begin_transaction()
        db_upgraded = False
        with db.conn:
            db_upgraded = db.upgrade_db()
        # Vacuum DB after a successful database upgrade. This can reduce space by 1/2 in cases of large
        # db migrations.
        if db_upgraded:
            print_and_log(
                logger,
                "Database upgraded, vacuuming to save space.",
            )
            db_stats = DedupeDB.get_db_stats(db)
            print_and_log(
                logger,
                f"Database filesize before vacuum: {db_stats.file_size} bytes.",
            )
            db.vacuum()
            db_stats = DedupeDB.get_db_stats(db)
            print_and_log(
                logger,
                f"Database filesize after vacuum: {db_stats.file_size} bytes.",
            )
        db_stats = DedupeDB.get_db_stats(db)

        print_and_log(
            logger,
            f"Database has {db_stats.num_videos} videos already perceptually hashed.",
        )
        print_and_log(
            logger,
            f"Database filesize: {db_stats.file_size} bytes.",
        )

        if clear_search_tree:
            db.begin_transaction()
            with db.conn:
                db.clear_search_tree()
            print("[green] Cleared the search tree.")

        if clear_search_cache:
            db.begin_transaction()
            with db.conn:
                db.clear_search_cache()
            print("[green] Cleared the search cache.")

    else:
        print_and_log(logger, f"Database not found. Creating one at '{DedupeDB.get_db_file_path()}'", logging.INFO)
        if not DedupeDB.get_db_dir().exists():
            DedupeDB.create_db_dir()
        db = DedupeDB.DedupeDb(DedupeDB.get_db_dir(), DedupeDB.get_db_name())
        db.init_connection()
        db.begin_transaction()
        with db.conn:
            db.create_tables()
        db_stats = DedupeDB.get_db_stats(db)

    deduper = HydrusVideoDeduplicator(
        db,
        client=hvdclient,
        similarity_threshold=threshold,
        job_count=job_count,
        failed_page_name=failed_page_name,
        custom_query=query,
    )

    if debug:
        deduper.hydlog.setLevel(logging.DEBUG)
        deduper._DEBUG = True

    try:
        num_similar_pairs = deduper.deduplicate(
            skip_hashing=skip_hashing,
        )
    except InvalidQuery as exc:
        # Queries can contain square brackets, which would be treated as formatting if they aren't escaped.
        print_and_log(logger, escape(exc.pretty_msg), logging.ERROR)
        exit_from_failure()
    finally:
        db.close()

    return num_similar_pairs


def print_options_on_crash(func):
    """Print the options that were used if there is an unexpected error because they're useful in bug reports."""

    @functools.wraps(func)
    def wrapper(**options):
        try:
            return func(**options)
        except typer.Exit:
            raise  # Not a crash.
        except Exception:
            # Never print the API key. The paths are left out because they can contain the user's name.
            private = ("api_key", "dedup_database_dir", "verify_cert")
            used_options = ", ".join(f"{name}={value}" for name, value in options.items() if name not in private)
            print(f"Options: {escape(used_options)}", file=sys.stderr)
            raise

    return wrapper


def run_main(gui: bool, is_executable: bool):
    print(f"[blue]Hydrus Video Deduplicator {__version__} [/]\n")
    if loaded_dotenv:
        # Note: This doesn't mean any values were actually loaded from the .env file.
        print(f"Config file found: '{find_dotenv()}'")
    if gui or config.hvd_gui:
        try:
            from hydrusvideodeduplicator.gui.gui import gui_main
        except ImportError as exc:
            print_and_log(
                logging.getLogger("main"),
                f"Failed to import GUI dependencies. Did you install the GUI dependencies? Error: {exc}",  # noqa: E501
                logging.FATAL,
            )
            raise typer.Exit(code=1) from exc

        gui_main(config)
    else:
        # Allow launching the GUI via CLI using --gui. This is required before running typer
        # because the typer checks if arguments exist, but we don't need any of the args for the GUI
        # to run.
        if len(sys.argv) > 1 and sys.argv[1] == "--gui":
            try:
                from hydrusvideodeduplicator.gui.gui import gui_main
            except ImportError as exc:
                print_and_log(
                    logging.getLogger("main"),
                    f"Failed to import GUI dependencies. Did you install the GUI dependencies? Error: {exc}",  # noqa: E501
                    logging.FATAL,
                )
                raise typer.Exit(code=1) from exc

            gui_main(config)
        else:
            try:
                # This is the same as typer.run() but without local variables in the output of unexpected errors.
                # They can contain the API key and users may share that output in bug reports which would be bad.
                app = typer.Typer(add_completion=False, pretty_exceptions_show_locals=False)
                app.command()(print_options_on_crash(main))
                app()
            except KeyboardInterrupt as exc:
                raise typer.Exit(-1) from exc
            except Exception as exc:
                # The program crashed. Print the error now because the Windows exe pauses below and its window closes
                # right after that. Python would only print the error after the pause so it couldn't be read in time.
                sys.excepthook(type(exc), exc, exc.__traceback__)
                raise SystemExit(1) from exc  # Exit without printing the error a second time.
            finally:
                if is_executable:
                    # Hang the console window for the CLI exe, because 99% of users will be running this
                    # interactively and will want this pause to see errors/the final results. The other 1% should file
                    # a Github issue if this causes them issues and they want some --no-interactive option, or they should just # noqa: E501
                    # run the Python install.
                    input("Press ENTER to exit...")


if __name__ == "__main__":
    run_main(gui=False)
