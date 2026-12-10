"""File implementations of PeriodLoader and PeriodSaver: one folder per period."""

import csv
import logging
from datetime import datetime, timedelta
from pathlib import Path
from peeps_scheduler import file_io
from peeps_scheduler.constants import RESPONSE_TIMESTAMP_FORMAT
from peeps_scheduler.models import Event, EventSequence, Peep
from peeps_scheduler.validation.parsers import SWITCH_PREFERENCE_TEXT
from peeps_scheduler.validation.period import PeriodData, load_and_validate_period

RESPONSES_CSV_FIELDS = [
    "Timestamp",
    "Email Address",
    "Name",
    "Primary Role",
    "Secondary Role",
    "Max Sessions",
    "Min Interval Days",
    "Availability",
    "Deep Dive Topics",
]


def period_year(period: str) -> int:
    """Return the year that the period name starts with."""
    name = Path(period).name
    try:
        return int(name[:4])
    except ValueError as exc:
        raise ValueError(f"cannot infer year from period '{name}' (expected YYYY prefix)") from exc


class FilePeriodLoader:
    """Loads a period from `<root>/<period>/`."""

    def __init__(self, root: Path | str):
        self.root = Path(root)

    def load(
        self,
        period: str,
        *,
        require_responses: bool = True,
        require_attendance: bool = False,
    ) -> PeriodData:
        year = period_year(period)
        period_path = self.root / period
        if not period_path.is_dir():
            raise FileNotFoundError(f"Period folder not found: {period_path}")
        return load_and_validate_period(
            str(period_path),
            year,
            allow_missing_responses=not require_responses,
            require_attendance=require_attendance,
        )


class FilePeriodSaver:
    """Saves a period to `<root>/<period>/`."""

    def __init__(self, root: Path | str):
        self.root = Path(root)

    def _period_path(self, period: str) -> Path:
        path = self.root / period
        path.mkdir(parents=True, exist_ok=True)
        return path

    def save_results(self, period: str, sequence: EventSequence) -> None:
        data = sequence.to_dict()
        topic_assignments = {
            event.id: event.topic for event in sequence.valid_events if event.topic is not None
        }
        if topic_assignments:
            data["topic_assignments"] = topic_assignments

        results_path = self._period_path(period) / "results.json"
        file_io.save_json(data, results_path)
        logging.info(f"Saved event sequence to {results_path}")

    def save_updated_members(self, period: str, peeps: list[Peep]) -> None:
        file_io.save_peeps_csv(peeps, self._period_path(period) / "members_updated.csv")
        logging.info("Updated members.csv ready for Google Sheets upload.")

    def save_period(self, period: str, data: PeriodData) -> None:
        """Write every file of the period, and results.json when it has results.

        period_config.json always lists the offered events, so each event keeps its
        order and an event that no member chose stays in the period.

        Raises FileExistsError, and writes nothing, when the folder holds an optional
        file that this data has no content for: a reload would return that old content.
        """
        optional_files = {
            "actual_attendance.json": (
                {"valid_events": [e.to_roster_dict() for e in data.attendance_events]}
                if data.attendance_events
                else None
            ),
            "results.json": (
                {
                    "valid_events": [
                        e.to_roster_dict(with_alternates=True) for e in data.results_events
                    ],
                    **(data.results_metrics or {}),
                }
                if data.results_events
                else None
            ),
        }
        stale = [
            name
            for name, content in optional_files.items()
            if content is None and (self.root / period / name).exists()
        ]
        if stale:
            raise FileExistsError(
                f"cannot save period '{period}': {self.root / period} holds "
                f"{', '.join(stale)}, which this period has no content for"
            )

        period_path = self._period_path(period)
        file_io.save_peeps_csv(data.peeps, period_path / "members.csv")
        _save_responses_csv(data, period_path / "responses.csv")
        file_io.save_json(_period_config(data), period_path / "period_config.json")
        for name, content in optional_files.items():
            if content is not None:
                file_io.save_json(content, period_path / name)


def _clock_time(moment: datetime) -> str:
    hour = moment.strftime("%I").lstrip("0")
    minutes = f":{moment:%M}" if moment.minute else ""
    return f"{hour}{minutes}{moment.strftime('%p').lower()}"


def _event_name(event: Event, with_end: bool = False) -> str:
    """Name an event the way the availability form does: 'Saturday June 6 - 4pm to 5:30pm'.

    Without `with_end`, the name stops at the start time.
    """
    date = event.date
    name = f"{date:%A %B} {date.day} - {_clock_time(date)}"
    if with_end:
        name += f" to {_clock_time(date + timedelta(minutes=event.duration_minutes))}"
    return name


def _save_responses_csv(data: PeriodData, path: Path) -> None:
    rows = [
        {
            "Timestamp": peep.responded_at.strftime(RESPONSE_TIMESTAMP_FORMAT),
            "Email Address": peep.email,
            "Name": peep.full_name,
            "Primary Role": peep.role.value.capitalize(),
            "Secondary Role": SWITCH_PREFERENCE_TEXT[peep.switch_pref],
            "Max Sessions": peep.event_limit,
            "Min Interval Days": peep.min_interval_days,
            "Availability": ", ".join(_event_name(event) for event in peep.availability),
            "Deep Dive Topics": ", ".join(peep.topic_votes),
        }
        for peep in data.peeps
        if peep.responded
    ]
    with path.open("w", newline="", encoding="utf-8") as csvfile:
        writer = csv.DictWriter(csvfile, fieldnames=RESPONSES_CSV_FIELDS)
        writer.writeheader()
        writer.writerows(rows)


def _period_config(data: PeriodData) -> dict:
    config = {"events": [_event_name(event, with_end=True) for event in data.events]}
    if data.cancelled_events:
        config["cancelled_events"] = [_event_name(event) for event in data.cancelled_events]
    if data.cancelled_member_availability:
        config["cancelled_member_availability"] = [
            {
                "member_email": entry.peep.email,
                "events": [_event_name(event) for event in entry.events],
            }
            for entry in data.cancelled_member_availability
        ]
    if data.partnership_requests:
        config["partnership_requests"] = [
            {
                "requester_email": request.requester.email,
                "target_emails": [peep.email for peep in request.target_peeps],
            }
            for request in data.partnership_requests
        ]
    if data.topics:
        config["topics"] = list(data.topics)
    if any(event.session_type for event in data.events):
        config["session_types"] = {
            _event_name(event): event.session_type.value
            for event in data.events
            if event.session_type
        }
    if data.future_topics:
        config["future_topics"] = {
            "options": data.future_topics.options,
            "max_votes": data.future_topics.max_votes,
        }
    return config
