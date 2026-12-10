"""The availability form as a template: base questions plus the questions a period needs.

The titles and option texts of the questions the scheduler reads are the ones the
responses parser expects, so a form built from here yields a responses.csv it can load.
"""

from dataclasses import dataclass
from typing import Literal
from peeps_scheduler.models import SessionType
from peeps_scheduler.period_io.files import event_name
from peeps_scheduler.validation.file_schemas.responses_csv import MOOT_INTERVAL_DAYS
from peeps_scheduler.validation.parsers import SWITCH_PREFERENCE_TEXT
from peeps_scheduler.validation.period import PeriodData

ItemKind = Literal["text", "paragraph", "radio", "checkbox", "dropdown"]

ROLE_OPTIONS = ("Leader", "Follower")

SPACING_OPTIONS = (
    "Same weekend (e.g., Friday + Saturday)",
    "Consecutive weekends (e.g., Saturday + the next Friday)",
    "At least 2 weeks between sessions",
    "N/A (no availability)",
)


@dataclass(frozen=True)
class FormItem:
    """One question of the form."""

    title: str
    kind: ItemKind
    options: tuple[str, ...] = ()
    required: bool = False
    help_text: str = ""
    max_select: int | None = None


def _events_need_spacing_question(data: PeriodData) -> bool:
    """Check if any pair of events is less than MOOT_INTERVAL_DAYS apart."""
    for i, event1 in enumerate(data.events):
        for event2 in data.events[i + 1 :]:
            gap_days = (event2.date - event1.date).days
            if gap_days < MOOT_INTERVAL_DAYS:
                return True
    return False


def _has_deep_dive(data: PeriodData) -> bool:
    """Check if any event is a deep dive session."""
    return any(event.session_type == SessionType.DEEP_DIVE for event in data.events)


def build_form_items(data: PeriodData) -> list[FormItem]:
    """Return the questions of the availability form for this period, in form order."""
    items = []

    items.append(FormItem(title="Name", kind="text", required=True))
    items.append(FormItem(title="Primary Role", kind="radio", options=ROLE_OPTIONS, required=True))
    items.append(
        FormItem(
            title="Secondary Role",
            kind="radio",
            options=tuple(SWITCH_PREFERENCE_TEXT.values()),
            required=False,
        )
    )

    if len(data.events) > 1:
        max_sessions_options = tuple(str(i) for i in range(len(data.events) + 1))
        items.append(
            FormItem(
                title="Max Sessions", kind="dropdown", options=max_sessions_options, required=True
            )
        )

    availability_options = tuple(event_name(event, with_end=True) for event in data.events)
    items.append(
        FormItem(
            title="Availability", kind="checkbox", options=availability_options, required=False
        )
    )

    if _events_need_spacing_question(data):
        items.append(
            FormItem(
                title="Session Spacing Preference",
                kind="radio",
                options=SPACING_OPTIONS,
                required=True,
            )
        )

    if data.topics:
        items.append(
            FormItem(
                title="Deep Dive Topics",
                kind="checkbox",
                options=tuple(data.topics),
                required=False,
            )
        )

    if data.future_topics:
        items.append(
            FormItem(
                title="Future Deep Dive Topics",
                kind="checkbox",
                options=tuple(data.future_topics.options),
                max_select=data.future_topics.max_votes,
                required=False,
            )
        )

    if not _has_deep_dive(data):
        items.append(FormItem(title="Partnership Preference", kind="paragraph", required=False))

    items.append(FormItem(title="Future Topic Suggestions", kind="paragraph", required=False))
    items.append(FormItem(title="Questions or Comments", kind="paragraph", required=False))

    return items
