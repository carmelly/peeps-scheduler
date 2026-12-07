"""File implementations of PeriodLoader and PeriodSaver: one folder per period."""

import csv
import logging
from pathlib import Path
from peeps_scheduler import file_io
from peeps_scheduler.constants import DATE_FORMAT
from peeps_scheduler.models import Event, EventSequence, Peep, Role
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
    "Event Duration",
    "Deep Dive Topics",
]

# The domain keeps no response time. One response per member survives the load,
# so any fixed time keeps the period the same.
RESPONSE_TIMESTAMP = "01/01/2000 00:00:00"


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

        Writes the responses with event rows, so each event keeps its id and an
        event that no member chose stays in the period.

        Raises FileExistsError, and writes nothing, when the folder holds an optional
        file that this data has no content for: a reload would return that old content.
        """
        config = _period_config(data)
        optional_files = {
            "period_config.json": config or None,
            "actual_attendance.json": (
                {"valid_events": [_roster_event(e) for e in data.attendance_events]}
                if data.attendance_events
                else None
            ),
            "results.json": (
                {
                    "valid_events": [
                        _roster_event(e, with_alternates=True) for e in data.results_events
                    ]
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
        for name, content in optional_files.items():
            if content is not None:
                file_io.save_json(content, period_path / name)


def _event_name(event: Event) -> str:
    """Name an event the way the availability form does: 'Saturday June 6 - 4:30pm'."""
    date = event.date
    hour = date.strftime("%I").lstrip("0")
    minutes = f":{date:%M}" if date.minute else ""
    return f"{date:%A %B} {date.day} - {hour}{minutes}{date.strftime('%p').lower()}"


def _save_responses_csv(data: PeriodData, path: Path) -> None:
    rows = [
        {"Name": f"Event: {_event_name(event)}", "Event Duration": event.duration_minutes}
        for event in data.events
    ]
    rows.extend(
        {
            "Timestamp": RESPONSE_TIMESTAMP,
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
    )
    with path.open("w", newline="", encoding="utf-8") as csvfile:
        writer = csv.DictWriter(csvfile, fieldnames=RESPONSES_CSV_FIELDS)
        writer.writeheader()
        writer.writerows(rows)


def _period_config(data: PeriodData) -> dict:
    config = {}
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
    return config


def _roster_entry(peep: Peep, role: Role) -> dict:
    return {"id": peep.id, "name": peep.display_name or peep.full_name, "role": role.value}


def _roster_event(event: Event, with_alternates: bool = False) -> dict:
    entry = {
        "id": event.id,
        "date": event.date.strftime(DATE_FORMAT),
        "duration_minutes": event.duration_minutes,
        "attendees": [
            _roster_entry(peep, Role.LEADER if peep in event.leaders else Role.FOLLOWER)
            for peep in event.attendees
        ],
    }
    if with_alternates:
        entry["alternates"] = [_roster_entry(peep, Role.LEADER) for peep in event.alt_leaders] + [
            _roster_entry(peep, Role.FOLLOWER) for peep in event.alt_followers
        ]
    if event.topic is not None:
        entry["topic"] = event.topic
    return entry
