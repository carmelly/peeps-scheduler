import logging
import re
from pydantic import BaseModel, ConfigDict, field_validator, model_validator
from peeps_scheduler.validation.errors import CheckFailures, ErrorCollector, in_files
from peeps_scheduler.validation.fields import EmailAddressStr, EventSpecList, SessionTypeMap
from peeps_scheduler.validation.file_schemas.attendance_json import (
    ActualAttendanceJsonSchema,
    RosterEntryJsonSchema,
)
from peeps_scheduler.validation.file_schemas.members_csv import (
    MemberCsvRowSchema,
    MembersCsvFileSchema,
)
from peeps_scheduler.validation.file_schemas.responses_csv import (
    ResponseCsvRowSchema,
    ResponsesCsvFileSchema,
)
from peeps_scheduler.validation.file_schemas.results_json import ResultsJsonSchema
from peeps_scheduler.validation.helpers import normalize_email_for_match
from peeps_scheduler.validation.parsers import EventSpec


class CancelledAvailabilityJsonSchema(BaseModel):
    """Schema for member's cancelled availability (email-based)."""

    model_config = ConfigDict(str_strip_whitespace=True)

    member_email: EmailAddressStr
    events: EventSpecList

    @model_validator(mode="before")
    @classmethod
    def check_required_fields(cls, data):
        """Check that required fields are present."""
        if not isinstance(data, dict):
            return data

        if "member_email" not in data:
            raise ValueError("member_email is required")
        if "events" not in data:
            raise ValueError("events is required")

        return data


class PartnershipRequestJsonSchema(BaseModel):
    """Schema for individual partnership request (email-based)."""

    model_config = ConfigDict(str_strip_whitespace=True)

    requester_email: EmailAddressStr
    target_emails: list[EmailAddressStr]

    @field_validator("target_emails", mode="after")
    @classmethod
    def validate_no_self_partnership(cls, v, info):
        """Ensure requester_email is NOT in target_emails."""
        if info.data.get("requester_email") in v:
            raise ValueError("requester cannot be in target_emails")
        return v


class FutureTopicsJsonSchema(BaseModel):
    """The vote on future deep-dive topics: its options and how many each member may pick."""

    model_config = ConfigDict(str_strip_whitespace=True)

    options: list[str]
    max_votes: int

    @field_validator("options", mode="after")
    @classmethod
    def validate_options(cls, v):
        """Validate that options have at least one entry, no commas, and no duplicates."""
        if not v:
            raise ValueError("at least one option is required")

        for option in v:
            if "," in option:
                raise ValueError("no commas allowed in options")

        normalized_lookup: dict[str, str] = {}
        for option in v:
            normalized = _normalize_topic(option).casefold()
            if normalized in normalized_lookup:
                raise ValueError("duplicate options after normalization")
            normalized_lookup[normalized] = option

        return v

    @field_validator("max_votes", mode="after")
    @classmethod
    def validate_max_votes(cls, v, info):
        """Validate that max_votes is between 1 and the number of options."""
        options = info.data.get("options", [])
        if v < 1 or v > len(options):
            raise ValueError(f"max_votes must be between 1 and {len(options)}")
        return v


class PeriodFileSchema(BaseModel):
    model_config = ConfigDict(extra="ignore")

    members: MembersCsvFileSchema
    responses: ResponsesCsvFileSchema
    results: ResultsJsonSchema | None = None
    attendance: ActualAttendanceJsonSchema = None
    cancelled_events: EventSpecList = []
    cancelled_member_availability: list[CancelledAvailabilityJsonSchema] = []
    partnership_requests: list[PartnershipRequestJsonSchema] = []
    topics: list[str] = []
    session_types: SessionTypeMap = {}
    # The offered events. From period_config.json when it has them, else from the responses.
    events: EventSpecList = []
    future_topics: FutureTopicsJsonSchema | None = None

    @field_validator("topics", mode="before")
    @classmethod
    def validate_topics_list(cls, v):
        if v is None:
            return []
        if isinstance(v, list):
            return v
        raise ValueError("topics must be a list")

    @field_validator("events", mode="after")
    @classmethod
    def validate_events_have_end_times(cls, v: list[EventSpec]):
        if any(event.duration_minutes is None for event in v):
            raise ValueError("events must give the end time")
        return v

    @model_validator(mode="after")
    def validate_cross_file(self):
        """Run every cross-file check and report each failure with its files."""
        errors = ErrorCollector()
        member_rows = self.members.root
        member_by_id = {row.id: row for row in member_rows}
        member_emails = {normalize_email_for_match(row.email_address) for row in member_rows}
        errors.run(validate_response_members, member_rows, self.responses.responses)

        member_availability_by_email = {
            normalize_email_for_match(row.email_address): row.availability
            for row in self.responses.responses
        }

        if not self.events:
            # Event rows carry the order of the period; availability alone does not.
            self.events = (
                self.responses.events
                if self.responses.event_rows
                else sorted(self.responses.events, key=lambda event: event.start)
            )

        offered_event_starts = {event.start for event in self.events}
        errors.run(validate_availability_offered, offered_event_starts, self.responses.responses)

        roster_entries: list[RosterEntryJsonSchema] = []

        if self.results:
            for event in self.results.valid_events:
                roster_entries.extend(event.attendees)
                roster_entries.extend(event.alternates)

        if self.attendance:
            for event in self.attendance.valid_events:
                roster_entries.extend(event.attendees)

        roster_files = ["members.csv"]
        roster_files += ["results.json"] if self.results else []
        roster_files += ["actual_attendance.json"] if self.attendance else []
        errors.run(in_files(*roster_files)(validate_roster_entries), member_by_id, roster_entries)
        errors.run(validate_partnerships, member_emails, self.partnership_requests)
        errors.run(
            validate_cancellations,
            offered_event_starts,
            member_emails,
            member_availability_by_email,
            self.cancelled_events,
            self.cancelled_member_availability,
        )
        errors.run(validate_session_types, offered_event_starts, self.session_types)
        errors.run(validate_topics, self.topics)
        # Topics in period_config.json and Deep Dive Topics votes in responses.csv must
        # come together. One without the other means the month was set up wrong (the
        # topic list or the form question is missing). Fail here rather than assign
        # topics nobody voted on, or drop the votes.
        has_response_topics = any(
            response.deep_dive_topics for response in self.responses.responses
        )
        topic_files = ["period_config.json", "responses.csv"]
        if self.topics and not has_response_topics and self.responses.responses:
            errors.fail("Deep Dive Topics missing from responses.csv", topic_files)
        if has_response_topics and not self.topics:
            errors.fail("topics missing from period_config.json", topic_files)
        errors.run(validate_event_references, offered_event_starts, self.results, self.attendance)

        errors.raise_if_any(type(self).__name__)
        filter_response_topics(self.responses.responses, self.topics)
        return self


@in_files("responses.csv", "members.csv")
def validate_response_members(
    member_rows: list[MemberCsvRowSchema],
    responses: list[ResponseCsvRowSchema],
) -> None:
    """Ensure responses reference active members in the roster."""
    member_by_email = {normalize_email_for_match(row.email_address): row for row in member_rows}
    missing_emails: list[str] = []
    inactive_names: list[str] = []

    for response in responses:
        normalized = normalize_email_for_match(response.email_address)
        member = member_by_email.get(normalized)
        if not member:
            missing_emails.append(response.email_address)
            continue
        if not member.active:
            inactive_names.append(response.full_name)

    messages = []
    if missing_emails:
        messages.append(f"response email not found: {sorted(set(missing_emails))}")
    if inactive_names:
        messages.append(f"response from inactive member: {sorted(set(inactive_names))}")
    if messages:
        raise CheckFailures(messages)


@in_files("period_config.json", "responses.csv")
def validate_availability_offered(
    offered_event_starts: set, responses: list[ResponseCsvRowSchema]
) -> None:
    """Ensure each availability event is an offered event; name the others as typed."""
    not_offered = [
        event.raw
        for response in responses
        for event in response.availability
        if event.start not in offered_event_starts
    ]
    if not_offered:
        raise ValueError(f"availability event not offered: {list(dict.fromkeys(not_offered))}")


def validate_roster_entries(
    member_by_id: dict[int, MemberCsvRowSchema],
    entries: list[RosterEntryJsonSchema],
) -> None:
    """Validate roster entries reference real members and match names."""
    missing_roster_ids: list[int] = []
    name_mismatches: list[int] = []

    for entry in entries:
        member = member_by_id.get(entry.id)
        if not member:
            missing_roster_ids.append(entry.id)
            continue
        if entry.name.casefold() != member.display_name.casefold():
            name_mismatches.append(entry.id)

    messages = []
    if missing_roster_ids:
        messages.append(f"roster id not found: {sorted(set(missing_roster_ids))}")
    if name_mismatches:
        messages.append(f"display name mismatch for roster id(s): {sorted(set(name_mismatches))}")
    if messages:
        raise CheckFailures(messages)


@in_files("period_config.json", "members.csv")
def validate_partnerships(
    member_emails: set[str],
    partnerships: list[PartnershipRequestJsonSchema] | None,
) -> None:
    """Ensure partnership requests reference valid member emails and are unique."""
    if not partnerships:
        return

    messages = []
    requester_emails = set(request.requester_email for request in partnerships)
    if len(requester_emails) != len(partnerships):
        messages.append("duplicate requester email in partnerships")

    for request in partnerships:
        requester_email = request.requester_email
        if normalize_email_for_match(requester_email) not in member_emails:
            messages.append(f"requester email not found: {requester_email}")

        missing_emails = [
            target_email
            for target_email in request.target_emails
            if normalize_email_for_match(target_email) not in member_emails
        ]
        if missing_emails:
            messages.append(f"target email not found: {sorted(set(missing_emails))}")

    if messages:
        raise CheckFailures(messages)


def _normalize_topic(value: str) -> str:
    return " ".join(re.sub(r"\([^)]*\)", "", value).split()).strip()


def _topic_lookup(topics: list[str]) -> dict[str, str]:
    lookup: dict[str, str] = {}
    for topic in topics:
        normalized = _normalize_topic(topic)
        if normalized:
            lookup.setdefault(normalized, topic)
    return lookup


@in_files("period_config.json", "responses.csv")
def validate_session_types(event_starts: set, session_types: dict) -> None:
    """Ensure each session type names an event that the responses offer."""
    if not session_types:
        return
    if not event_starts:
        raise ValueError("session types require responses with events")
    missing = sorted(start.isoformat() for start in session_types if start not in event_starts)
    if missing:
        raise ValueError(f"session type event not found: {missing}")


@in_files("period_config.json")
def validate_topics(topics: list[str] | None) -> None:
    """Ensure topics are non-empty strings with no normalized duplicates."""
    if not topics:
        return

    messages = []
    normalized_lookup: dict[str, str] = {}
    for topic in topics:
        if not isinstance(topic, str):
            messages.append("topics must be strings")
            continue
        normalized = _normalize_topic(topic)
        if not normalized:
            messages.append("topics cannot be blank")
            continue
        if normalized in normalized_lookup and normalized_lookup[normalized] != topic:
            messages.append(
                "topics contains duplicate entries after normalization: "
                f"'{normalized_lookup[normalized]}' and '{topic}'"
            )
        normalized_lookup.setdefault(normalized, topic)
    if messages:
        raise CheckFailures(list(dict.fromkeys(messages)))


def filter_response_topics(responses: list, topics: list[str] | None) -> None:
    """Filter response deep_dive_topics to only those in the period topic list."""
    if not topics:
        for response in responses:
            response.deep_dive_topics = []
        return

    lookup = _topic_lookup(topics)
    for response in responses:
        filtered = []
        for topic in response.deep_dive_topics:
            normalized = _normalize_topic(topic)
            if normalized in lookup:
                filtered.append(lookup[normalized])
        response.deep_dive_topics = filtered


@in_files("period_config.json", "responses.csv", "members.csv")
def validate_cancellations(
    event_starts: set,
    member_emails: set[str],
    member_availability_by_email: dict[str, EventSpecList],
    cancelled_events: list[EventSpec] | None,
    cancelled_availability: list[CancelledAvailabilityJsonSchema] | None,
) -> None:
    """Ensure cancellation references map to known events and members."""
    if not event_starts:
        if cancelled_events or cancelled_availability:
            raise ValueError("cancellations require responses with events")
        return

    messages = []
    if cancelled_events:
        missing_cancelled = [
            event.raw for event in cancelled_events if event.start not in event_starts
        ]
        if missing_cancelled:
            messages.append(f"cancelled event not found: {missing_cancelled}")

    if cancelled_availability:
        missing_emails = [
            entry.member_email
            for entry in cancelled_availability
            if normalize_email_for_match(entry.member_email) not in member_emails
        ]
        if missing_emails:
            messages.append(
                f"cancelled availability email not found: {sorted(set(missing_emails))}"
            )

        missing_events = []
        for entry in cancelled_availability:
            for event in entry.events:
                if event.start not in event_starts:
                    missing_events.append(event.raw)
        if missing_events:
            messages.append(f"cancelled availability event not found: {missing_events}")

        # A cancelled event must be in the member's original availability. Unknown members
        # and unknown events are reported above, so they are left out here.
        for entry in cancelled_availability:
            member_email_norm = normalize_email_for_match(entry.member_email)
            if member_email_norm not in member_emails:
                continue
            member_avail = member_availability_by_email.get(member_email_norm, [])
            member_starts = {event.start for event in member_avail}
            missing_member_events = [
                event.raw
                for event in entry.events
                if event.start in event_starts and event.start not in member_starts
            ]
            if missing_member_events:
                messages.append(
                    "cancelled availability event not in member's original availability "
                    f"for {entry.member_email}: {missing_member_events}"
                )

    if messages:
        raise CheckFailures(messages)


@in_files("responses.csv", "results.json")
def validate_event_references(
    event_starts: set,
    results: ResultsJsonSchema | None,
    attendance: ActualAttendanceJsonSchema | None,
) -> None:
    """
    Check results and attendance event dates against responses.events.

    A hand-made schedule can hold an event that no response offered. It loads, and
    each such event is logged as a warning.

    Note: Attendance events can exist without responses (apply-results workflow),
    but results always require responses since they represent scheduled output.
    """
    if results:
        if not event_starts:
            raise ValueError("results require responses with events")
        _warn_not_offered("results.json", results.valid_events, event_starts)

    if attendance and event_starts:
        _warn_not_offered("actual_attendance.json", attendance.valid_events, event_starts)


def _warn_not_offered(file_name: str, recorded_events: list, event_starts: set) -> None:
    for event in recorded_events:
        if event.start_dt not in event_starts:
            logging.warning(
                f"{file_name}: event {event.legacy_id} on {event.start_dt:%Y-%m-%d %H:%M} "
                "is not an offered event (no response offered it); loaded as recorded"
            )
