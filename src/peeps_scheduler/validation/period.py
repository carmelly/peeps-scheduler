"""
Period data loading and orchestration.

Provides composable functions for loading, validating, and converting period data.
"""

import json
import logging
from dataclasses import dataclass
from pathlib import Path
from pydantic import ValidationError
from peeps_scheduler import file_io
from peeps_scheduler.constants import DATE_FORMAT, DEFAULT_TIMEZONE
from peeps_scheduler.models import (
    CancelledMemberAvailability,
    Event,
    FutureTopics,
    PartnershipRequest,
    Peep,
    Role,
)
from peeps_scheduler.validation.builders import (
    build_attendance_events,
    build_cancelled_availability,
    build_cancelled_events,
    build_events,
    build_partnerships,
    build_peeps,
    build_results_events,
)
from peeps_scheduler.validation.errors import (
    CrossFileError,
    FileValidationError,
    MultiFileValidationError,
)
from peeps_scheduler.validation.fields import ValidationContext
from peeps_scheduler.validation.file_schemas.period import PeriodFileSchema


@dataclass(frozen=True)
class PeriodData:
    """Everything needed to run the scheduler."""

    peeps: list[Peep]
    events: list[Event]
    results_events: list[Event] = ()
    attendance_events: list[Event] = ()
    cancelled_events: list[Event] = ()
    cancelled_member_availability: list[CancelledMemberAvailability] = ()
    partnership_requests: list[PartnershipRequest] = ()
    topics: list[str] = ()
    future_topics: FutureTopics | None = None
    # The run metrics of results.json that the file holds; None for a hand-made schedule.
    results_metrics: dict | None = None


def load_and_validate_period(
    period_path: str,
    year: int,
    allow_missing_responses: bool = False,
    require_attendance: bool = False,
) -> PeriodData:
    """
    Load, validate, and convert period data to domain objects.

    Single entry point for scheduler workflow. Composes all period loading steps.

    Args:
        period_path: Path to period directory
        year: Year for validation context

    Returns:
        PeriodData with all validated and converted components

    Raises:
        FileNotFoundError: If required files missing
        FileValidationError: If validation fails
    """
    raw = load_period_files(
        period_path,
        allow_missing_responses=allow_missing_responses,
        require_attendance=require_attendance,
    )
    ctx = ValidationContext(year=year, tz=DEFAULT_TIMEZONE)
    try:
        period_schema = PeriodFileSchema.model_validate(raw, context={"ctx": ctx})
    except ValidationError as exc:
        raise period_validation_error(exc, Path(period_path)) from exc
    period_data = to_period_data(period_schema, year)
    period_name = Path(period_path).name
    _warn_over_cap(period_name, "results.json", period_data.results_events)
    _warn_over_cap(period_name, "actual_attendance.json", period_data.attendance_events)
    return period_data


def _warn_over_cap(period_name: str, file_name: str, events: list[Event]) -> None:
    """Log each recorded role above the class cap; the roster loads as recorded."""
    for event in events:
        for role, attendees in ((Role.LEADER, event.leaders), (Role.FOLLOWER, event.followers)):
            if len(attendees) > event.max_role:
                logging.warning(
                    f"{period_name} {file_name}: event {event.id} on "
                    f"{event.date.strftime(DATE_FORMAT)} has {len(attendees)} {role.value}s, "
                    f"above the class cap of {event.max_role}; loaded as recorded"
                )


_FILE_OF_FIELD = {
    "members": "members.csv",
    "responses": "responses.csv",
    "results": "results.json",
    "attendance": "actual_attendance.json",
    "cancelled_events": "period_config.json",
    "cancelled_member_availability": "period_config.json",
    "partnership_requests": "period_config.json",
    "topics": "period_config.json",
    "session_types": "period_config.json",
}


def _files_of_error(error: dict) -> tuple[str, ...]:
    """Name the files an error comes from; empty when it cannot tell."""
    cross_file = (error.get("ctx") or {}).get("error")
    if isinstance(cross_file, CrossFileError):
        return tuple(cross_file.files)
    loc = error.get("loc") or ()
    file_name = _FILE_OF_FIELD.get(loc[0]) if loc else None
    return (file_name,) if file_name else ()


def period_validation_error(
    error: ValidationError, period_dir: Path
) -> FileValidationError | MultiFileValidationError:
    """Group the errors by the files they name; one group is a FileValidationError."""
    errors_by_files: dict[tuple[str, ...], list[dict]] = {}
    for err in error.errors():
        errors_by_files.setdefault(_files_of_error(err), []).append(err)
    file_errors = [
        FileValidationError(
            ", ".join(str(period_dir / name) for name in names) or str(period_dir),
            error,
            errors=errors,
        )
        for names, errors in errors_by_files.items()
    ]
    return file_errors[0] if len(file_errors) == 1 else MultiFileValidationError(file_errors)


def load_period_files(
    period_path: str,
    allow_missing_responses: bool = False,
    require_attendance: bool = False,
) -> dict:
    """
    Load raw CSV/JSON files from period directory.

    Returns dict formatted for PeriodFileSchema validation.

    Raises:
        FileNotFoundError: If required files (members.csv, responses.csv) missing
    """
    period_dir = Path(period_path)

    # Define file paths
    members_file = period_dir / "members.csv"
    responses_file = period_dir / "responses.csv"
    results_file = period_dir / "results.json"
    attendance_file = period_dir / "actual_attendance.json"
    period_config_file = period_dir / "period_config.json"

    # Check required files exist
    if not members_file.is_file():
        raise FileNotFoundError(f"Required file not found: {members_file}")
    if not responses_file.is_file() and not allow_missing_responses:
        raise FileNotFoundError(f"Required file not found: {responses_file}")
    if require_attendance and not attendance_file.is_file():
        raise FileNotFoundError(f"Required file not found: {attendance_file}")

    # Load required CSV files using file_io (gets normalization)
    member_rows = file_io.load_csv(str(members_file))
    response_rows = file_io.load_csv(str(responses_file)) if responses_file.is_file() else []

    event_rows = []
    response_data_rows = []
    for row in response_rows:
        name = (row.get("Name") or "").strip()
        if name.startswith("Event:"):
            event_rows.append({**row, "Name": name.split("Event:", 1)[1].strip()})
        else:
            response_data_rows.append(row)

    # Load optional period_config.json (contains cancellations, partnerships, topics)
    period_config_data = {}
    if period_config_file.is_file():
        with period_config_file.open() as f:
            period_config_data = json.load(f)

    period_data = {
        "members": member_rows,
        "responses": {
            "responses": response_data_rows,
            "event_rows": event_rows or None,
        },
        "cancelled_events": period_config_data.get("cancelled_events", []),
        "cancelled_member_availability": period_config_data.get(
            "cancelled_member_availability", []
        ),
        "partnership_requests": period_config_data.get("partnership_requests", []),
        "topics": period_config_data.get("topics", []),
        "session_types": period_config_data.get("session_types", {}),
    }

    if "events" in period_config_data:
        period_data["events"] = period_config_data["events"]

    if "future_topics" in period_config_data:
        period_data["future_topics"] = period_config_data["future_topics"]

    if results_file.is_file():
        with results_file.open() as f:
            period_data["results"] = json.load(f)

    if attendance_file.is_file():
        with attendance_file.open() as f:
            period_data["attendance"] = json.load(f)

    return period_data


def to_period_data(period_schema: PeriodFileSchema, year: int) -> PeriodData:
    """
    Convert PeriodFileSchema to PeriodData domain object.

    Args:
        period_schema: Validated PeriodFileSchema object
        year: Year for context

    Returns:
        PeriodData with all components assembled
    """
    # The schema orders the offered events; their index is the event id.
    events = build_events(
        period_schema.events, preserve_order=True, session_types=period_schema.session_types
    )
    peeps = build_peeps(period_schema.members.root, period_schema.responses, events)
    results_events = build_results_events(period_schema.results, peeps)
    attendance_events = build_attendance_events(period_schema.attendance, peeps)
    cancelled_events = build_cancelled_events(period_schema.cancelled_events, events)
    cancelled_availability = build_cancelled_availability(
        period_schema.cancelled_member_availability, peeps, events
    )
    partnership_requests = build_partnerships(period_schema.partnership_requests, peeps)
    future_topics = None
    if period_schema.future_topics:
        future_topics = FutureTopics(
            options=period_schema.future_topics.options,
            max_votes=period_schema.future_topics.max_votes,
        )

    return PeriodData(
        peeps=peeps,
        events=events,
        results_events=results_events,
        attendance_events=attendance_events,
        cancelled_events=cancelled_events,
        cancelled_member_availability=cancelled_availability,
        partnership_requests=partnership_requests,
        topics=period_schema.topics,
        future_topics=future_topics,
        results_metrics=period_schema.results.metrics() if period_schema.results else None,
    )
