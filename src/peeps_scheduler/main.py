import argparse
import logging
import os
import sys
from datetime import date
from pathlib import Path
import argcomplete
from peeps_scheduler import constants, utils
from peeps_scheduler.data_manager import get_data_manager
from peeps_scheduler.form_spec import write_form_spec
from peeps_scheduler.members import add_member_to_file
from peeps_scheduler.period_io import FilePeriodLoader, FilePeriodSaver, PeriodLoader, PeriodSaver
from peeps_scheduler.scheduler import Scheduler
from peeps_scheduler.validation import FileValidationError, MultiFileValidationError, PeriodData


def _load_or_exit(loader: PeriodLoader, period: str, **requirements) -> PeriodData:
    try:
        return loader.load(period, **requirements)
    except (FileValidationError, MultiFileValidationError, FileNotFoundError) as exc:
        logging.error(str(exc))
        sys.exit(1)


def run_schedule(period: str, loader: PeriodLoader, saver: PeriodSaver, max_events: int):
    period_data = _load_or_exit(loader, period)
    scheduler = Scheduler(
        period_data=period_data,
        period=period,
        saver=saver,
        max_events=max_events,
    )
    return scheduler.run()


def apply_results(period: str, loader: PeriodLoader, saver: PeriodSaver):
    period_data = _load_or_exit(loader, period, require_responses=False, require_attendance=True)
    scheduler = Scheduler(period_data=period_data, period=period, saver=saver)
    scheduler.apply_results()
    return True


def _file_store() -> tuple[FilePeriodLoader, FilePeriodSaver]:
    root = get_data_manager().get_original_data_path()
    return FilePeriodLoader(root), FilePeriodSaver(root)


def _data_root() -> Path:
    return get_data_manager().get_original_data_path()


def main():
    # Default from environment if available
    default_data_folder = os.getenv("DATA_FOLDER")

    parser = argparse.ArgumentParser(description="Peeps Event Scheduler CLI")
    parser.add_argument("--verbose", action="store_true", help="Enable verbose (DEBUG) logging")

    subparsers = parser.add_subparsers(dest="command")

    # Run command
    run_parser = subparsers.add_parser("run", help="Run the scheduler")
    run_parser.add_argument(
        "--data-folder",
        type=str,
        default=default_data_folder,
        required=(default_data_folder is None),
        help="Path to data folder",
    )
    run_parser.add_argument(
        "--max-events",
        type=int,
        default=constants.DEFAULT_MAX_EVENTS,
        help="Maximum number of events to schedule",
    )

    # Apply results command
    apply_parser = subparsers.add_parser(
        "apply-results", help="Apply actual attendance to update members CSV"
    )
    apply_parser.add_argument(
        "--period-folder",
        required=True,
        help="Path to period folder containing actual_attendance.json, members.csv, and responses.csv",
    )

    # Availability report command
    availability_parser = subparsers.add_parser(
        "availability-report", help="Generate availability report from responses"
    )
    availability_parser.add_argument(
        "--data-folder",
        type=str,
        default=default_data_folder,
        required=(default_data_folder is None),
        help="Path to data folder",
    )

    # Pretty results command
    pretty_results_parser = subparsers.add_parser(
        "pretty-results", help="Pretty-print results.json for quick review"
    )
    pretty_results_parser.add_argument(
        "--period-folder",
        required=True,
        help="Period slug (e.g., 2026-02)",
    )
    pretty_results_parser.add_argument(
        "--results-file",
        default="results.json",
        help="Results filename (default: results.json)",
    )
    pretty_results_parser.add_argument(
        "--markdown",
        action="store_true",
        help="Print Notion-ready markdown",
    )
    pretty_results_parser.add_argument(
        "--attendance",
        action="store_true",
        help="Build from actual_attendance.json in the past-session format; requires --markdown",
    )

    # Add member command
    add_member_parser = subparsers.add_parser(
        "add-member", help="Add a new member to the members.csv file"
    )
    add_member_parser.add_argument(
        "--period-folder",
        required=True,
        help="Period folder containing members.csv",
    )
    add_member_parser.add_argument(
        "--name",
        required=True,
        help="Full name of the member",
    )
    add_member_parser.add_argument(
        "--role",
        required=True,
        choices=["Leader", "Follower"],
        help="Role of the member",
    )
    add_member_parser.add_argument(
        "--email",
        default=None,
        help="Email address (optional)",
    )
    add_member_parser.add_argument(
        "--display-name",
        default=None,
        help="Display name (optional)",
    )
    add_member_parser.add_argument(
        "--date-joined",
        required=True,
        type=date.fromisoformat,
        metavar="YYYY-MM-DD",
        help="Date joined in ISO format",
    )
    add_member_parser.add_argument(
        "--guest",
        action="store_true",
        help="Mark as guest",
    )
    add_member_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Dry run without writing to file",
    )

    # Build form command
    build_form_parser = subparsers.add_parser("build-form", help="Build form_spec.json")
    build_form_parser.add_argument(
        "--period-folder",
        required=True,
        help="Period folder (e.g., 2026-06)",
    )
    build_form_parser.add_argument(
        "--out",
        type=Path,
        default=None,
        help="Output path (optional)",
    )
    build_form_parser.add_argument(
        "--apps-script-dir",
        type=Path,
        default=Path("scripts/apps-script"),
        help="Apps Script project directory; spec is also written there as form_spec.js when the folder exists",
    )

    build_form_parser.add_argument(
        "--sheet-id",
        default=None,
        help="Destination Sheet id, instead of the one in form_defaults.json (for a test run)",
    )

    argcomplete.autocomplete(parser)
    args = parser.parse_args()

    if args.command == "pretty-results" and args.attendance and not args.markdown:
        pretty_results_parser.error("--attendance requires --markdown")

    utils.setup_logging(verbose=args.verbose)

    # Routing logic
    if args.command == "run":
        run_schedule(args.data_folder, *_file_store(), max_events=args.max_events)
    elif args.command == "apply-results":
        apply_results(args.period_folder, *_file_store())
    elif args.command == "availability-report":
        from peeps_scheduler.availability_report import run_availability_report

        run_availability_report(args.data_folder)
    elif args.command == "pretty-results":
        utils.print_results_summary(
            args.period_folder,
            results_filename=args.results_file,
            markdown=args.markdown,
            attendance=args.attendance,
        )
    elif args.command == "add-member":
        try:
            dm = get_data_manager()
            members_path = Path(dm.get_period_path(args.period_folder)) / "members.csv"
            report = add_member_to_file(
                members_path,
                name=args.name,
                role=args.role,
                email=args.email,
                display_name=args.display_name,
                date_joined=args.date_joined,
                guest=args.guest,
                dry_run=args.dry_run,
            )
            print(report)
        except (FileNotFoundError, ValueError) as exc:
            logging.error(str(exc))
            sys.exit(1)
    elif args.command == "build-form":
        try:
            path = write_form_spec(
                args.period_folder,
                FilePeriodLoader(_data_root()),
                _data_root(),
                out=args.out,
                apps_script_dir=args.apps_script_dir,
                sheet_id=args.sheet_id,
            )
            print(path)
        except (FileNotFoundError, ValueError, FileValidationError) as exc:
            logging.error(str(exc))
            sys.exit(1)
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
