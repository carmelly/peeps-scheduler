import itertools
import logging
import re
from datetime import datetime
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    NonNegativeInt,
    PositiveInt,
    field_validator,
    model_validator,
)
from peeps_scheduler.constants import RESPONSE_TIMESTAMP_FORMAT
from peeps_scheduler.models import SwitchPreference
from peeps_scheduler.validation.errors import ErrorCollector
from peeps_scheduler.validation.fields import (
    EmailAddressStr,
    EventNameOldFormatStr,
    EventSpecList,
    OptionalPersonNameStr,
    PersonNameStr,
    RoleEnum,
)
from peeps_scheduler.validation.helpers import normalize_email_for_match, validate_unique
from peeps_scheduler.validation.parsers import (
    NO_AVAILABILITY_TEXT,
    EventSpec,
    parse_event_name,
    parse_switch_preference,
)

# Events this far apart make the form's interval question moot.
MOOT_INTERVAL_DAYS = 14


def _strip_parenthetical(value: str) -> str:
    if not value:
        return ""
    return re.sub(r"\([^)]*\)", "", value)


def _normalize_topic(value: str) -> str:
    return " ".join(_strip_parenthetical(value).split()).strip()


class ResponseCsvRowSchema(BaseModel):
    """Schema for validating response rows in responses.csv."""

    model_config = ConfigDict(str_strip_whitespace=True)

    # Required fields
    full_name: PersonNameStr = Field(alias="Name")
    timestamp: datetime = Field(alias="Timestamp")
    email_address: EmailAddressStr = Field(alias="Email Address")
    primary_role: RoleEnum = Field(alias="Primary Role")
    # None only when the column is missing; ResponsesCsvFileSchema fills the moot value.
    max_sessions: NonNegativeInt | None = Field(alias="Max Sessions", default=None)
    min_interval_days: NonNegativeInt | None = Field(alias="Min Interval Days", default=None)

    # Optional fields
    display_name: OptionalPersonNameStr = Field(alias="Display Name", default=None)
    secondary_role: SwitchPreference | None = Field(alias="Secondary Role", default=None)
    availability: EventSpecList = Field(alias="Availability")
    deep_dive_topics: list[str] = Field(alias="Deep Dive Topics", default_factory=list)

    @field_validator("timestamp", mode="before")
    @classmethod
    def validate_timestamp(cls, v):
        """Validate Timestamp: must be valid datetime string."""
        if not isinstance(v, str):
            raise ValueError("Timestamp must be a string")
        try:
            return datetime.strptime(v, RESPONSE_TIMESTAMP_FORMAT)
        except ValueError as e:
            raise ValueError(f"Timestamp format not recognized: {v}") from e

    @field_validator("max_sessions", mode="before")
    @classmethod
    def validate_max_sessions(cls, v):
        """The form's answer for no availability stands for 0 sessions."""
        if isinstance(v, str) and v.strip() == NO_AVAILABILITY_TEXT:
            return 0
        return v

    @field_validator("secondary_role", mode="before")
    @classmethod
    def validate_secondary_role(cls, v):
        """Validate Secondary Role: optional field for role preferences."""
        if v is None or v == "":
            return None
        if not isinstance(v, str):
            raise ValueError("Secondary Role must be a string")
        return parse_switch_preference(v)

    @field_validator("deep_dive_topics", mode="before")
    @classmethod
    def validate_deep_dive_topics(cls, v):
        """Parse optional deep dive topics from a comma-separated string."""
        if v is None:
            return []
        if isinstance(v, list):
            normalized = [_normalize_topic(str(item)) for item in v]
            return [item for item in normalized if item]
        if isinstance(v, str):
            if v.strip() == "":
                return []
            cleaned = _strip_parenthetical(v)
            parts = [part.strip() for part in cleaned.split(",")]
            normalized = [_normalize_topic(part) for part in parts]
            return [part for part in normalized if part]
        raise ValueError("Deep Dive Topics must be a comma-separated string")

    @field_validator("availability", mode="after")
    @classmethod
    def validate_consistent_format(cls, v: EventSpecList):
        """Availability strings must all either include duration or not"""
        if not v:
            # Empty availability is valid (member not available this period)
            return v
        has_duration_list = [event.duration_minutes is not None for event in v]
        if len(set(has_duration_list)) != 1:
            raise ValueError("format must match in Availability: all events must use same format")
        return v


class EventRowCsvSchema(BaseModel):
    """Schema for validating event header rows in responses.csv"""

    model_config = ConfigDict(str_strip_whitespace=True)

    name: EventNameOldFormatStr = Field(alias="Name")
    duration_minutes: PositiveInt = Field(alias="Event Duration")

    start_dt: datetime | None = None

    @model_validator(mode="after")
    def populate_start_dt(self, info):
        ctx = info.context["ctx"]
        parsed_event = parse_event_name(self.name, ctx.year, ctx.tz)
        self.start_dt = parsed_event.start
        return self


class ResponsesCsvFileSchema(BaseModel):
    responses: list[ResponseCsvRowSchema]
    event_rows: list[EventRowCsvSchema] | None = None
    events: list[EventSpec] = Field(default_factory=list)

    @field_validator("responses", mode="after")
    @classmethod
    def keep_newest_response_per_email(cls, v):
        """Keep only the newest response per email; a resubmitted form replaces the older one."""
        newest_by_email = {}
        for row in v:
            key = normalize_email_for_match(row.email_address)
            kept = newest_by_email.get(key)
            if kept is None:
                newest_by_email[key] = row
                continue
            newer, older = (row, kept) if row.timestamp >= kept.timestamp else (kept, row)
            logging.warning(
                f"Duplicate response for {row.email_address}: using {newer.timestamp}, "
                f"ignoring {older.timestamp}"
            )
            newest_by_email[key] = newer
        kept_rows = {id(row) for row in newest_by_email.values()}
        return [row for row in v if id(row) in kept_rows]

    @field_validator("event_rows", mode="after")
    @classmethod
    def validate_unique_event_rows(cls, v):
        """If event_rows exist, ensure all event starts are unique."""
        if v:
            starts = [row.start_dt for row in v if row.start_dt]
            validate_unique(starts, msg="duplicate event start")
        return v

    @model_validator(mode="after")
    def validate_and_fill(self):
        """Set the events, fill the moot session columns, and report every failed check."""
        errors = ErrorCollector()
        if self.event_rows:
            errors.run(_validate_old_format_availability, self.responses)
            errors.run(_validate_events_exist_in_event_rows, self.event_rows, self.responses)
        self.events = _extract_events(self.event_rows, self.responses)
        errors.run(_fill_max_sessions, self.responses, self.events)
        errors.run(_fill_min_interval_days, self.responses, self.events)
        errors.raise_if_any(type(self).__name__)
        return self


def _validate_old_format_availability(responses: list[ResponseCsvRowSchema]) -> None:
    """With event rows, availability uses the old format (no duration)."""
    for response in responses:
        for parsed in response.availability:
            if parsed.duration_minutes is not None:
                raise ValueError("availability must use old format when event rows exist")


def _validate_events_exist_in_event_rows(
    event_rows: list[EventRowCsvSchema], responses: list[ResponseCsvRowSchema]
) -> None:
    event_row_starts = {row.start_dt for row in event_rows if row.start_dt}
    unknown_availability = [
        parsed.raw
        for response in responses
        for parsed in response.availability
        if parsed.start not in event_row_starts
    ]
    if unknown_availability:
        raise ValueError(
            "availability includes event not in event rows: "
            f"{list(dict.fromkeys(unknown_availability))}"
        )


def _extract_events(
    event_rows: list[EventRowCsvSchema] | None, responses: list[ResponseCsvRowSchema]
) -> list[EventSpec]:
    """The event rows when they exist, else the availability deduplicated by start."""
    if event_rows:
        return [
            EventSpec(start=row.start_dt, duration_minutes=row.duration_minutes, raw=row.name)
            for row in event_rows
        ]
    unique_events_map = {}
    for response in responses:
        for event_spec in response.availability:
            unique_events_map.setdefault(event_spec.start, event_spec)
    return list(unique_events_map.values())


def _fill_max_sessions(responses: list[ResponseCsvRowSchema], events: list[EventSpec]) -> None:
    """Fill Max Sessions when the form left out the question because it was moot."""
    if any(response.max_sessions is None for response in responses):
        if len(events) != 1:
            raise ValueError(
                "Max Sessions column missing from responses.csv; "
                "it can be left out only when the period has one event"
            )
        for response in responses:
            response.max_sessions = 1


def _fill_min_interval_days(responses: list[ResponseCsvRowSchema], events: list[EventSpec]) -> None:
    """Fill Min Interval Days when the form left out the question because it was moot."""
    if any(response.min_interval_days is None for response in responses):
        starts = sorted(event.start.date() for event in events)
        gaps = [(later - earlier).days for earlier, later in itertools.pairwise(starts)]
        if any(gap < MOOT_INTERVAL_DAYS for gap in gaps):
            raise ValueError(
                "Min Interval Days column missing from responses.csv; "
                f"it can be left out only when events are {MOOT_INTERVAL_DAYS} "
                "or more days apart"
            )
        for response in responses:
            response.min_interval_days = 0
