"""The availability form as a template: base questions plus the questions a period needs.

The titles and option texts of the questions the scheduler reads are the ones the
responses parser expects, so a form built from here yields a responses.csv it can load.
"""

from dataclasses import dataclass
from datetime import date, timedelta
from typing import Literal
from peeps_scheduler.models import SessionType
from peeps_scheduler.period_io.files import event_name
from peeps_scheduler.validation.file_schemas.responses_csv import MOOT_INTERVAL_DAYS
from peeps_scheduler.validation.parsers import (
    CONSECUTIVE_WEEKENDS_TEXT,
    NO_AVAILABILITY_TEXT,
    SAME_WEEKEND_TEXT,
    SWITCH_PREFERENCE_TEXT,
    TWO_WEEKS_APART_TEXT,
)
from peeps_scheduler.validation.period import PeriodData

ItemKind = Literal["text", "paragraph", "radio", "checkbox", "dropdown"]

ROLE_OPTIONS = ("Leader", "Follower")

NAME_HELP = "Enter your full name as you would like it to appear on the attendance list."
PRIMARY_ROLE_HELP = "Choose the role you would like to focus on this month."
SECONDARY_ROLE_HELP = (
    "If you dance both roles, how should we use your secondary role? "
    "This helps us balance sessions and get you into as many as possible."
)
MAX_SESSIONS_HELP = (
    "How many times would you like to attend within this time period if there is space?"
)
AVAILABILITY_HELP = (
    "Select all dates you can reasonably commit to attending. "
    "Assume two hours maximum class time -- some classes may be shorter.\n\n"
    "No availability this month? That's okay! Please still submit this form with no dates "
    "selected so we know you're active and want to be considered for future scheduling."
)
SPACING_HELP = (
    "If you're selected for multiple sessions, what's the closest spacing you're comfortable with?"
)
DEEP_DIVE_TOPICS_HELP = (
    "Choose the topics you are most interested in learning this month. "
    "Your votes help choose the topic of each session you are scheduled in."
)
PARTNERSHIP_HELP = (
    "If you'd like to be scheduled with a specific partner, enter their name below "
    "(otherwise leave blank). We'll do our best to pair you at least once per month, "
    "but it's not guaranteed. For the best chance, be sure to list each other and align "
    "your availability on as many dates as possible."
)
TOPIC_SUGGESTIONS_HELP = (
    "What deep-dive topics (new or repeats) would you like to see in the future?"
)
COMMENTS_HELP = (
    "Share anything you want to say about this process, our general communication, "
    "group membership, etc.\n\n"
    "This is also the place where you can let us know if you have any special circumstances "
    "this month that we can try to accommodate."
)


def _future_topics_help(max_votes: int) -> str:
    return (
        f"Choose up to {max_votes} topics you are interested in exploring in upcoming deep dives. "
        "These answers will determine what topics are offered in our next deep-dive month."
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


def _weekend_number(day: date) -> int:
    """Number the week that runs Friday to Thursday; a Friday to Sunday weekend shares one number."""
    return (day + timedelta(days=2)).toordinal() // 7


def _spacing_options(data: PeriodData) -> tuple[str, ...]:
    """Return the spacing answers that fit the event pairs, or none when there is no choice.

    An answer is offered when a pair of events of its kind exists. The question is only worth
    asking when at least two such answers exist.
    """
    kinds = set()
    for i, event1 in enumerate(data.events):
        for event2 in data.events[i + 1 :]:
            gap_days = abs((event2.date - event1.date).days)
            weekends_apart = abs(_weekend_number(event2.date) - _weekend_number(event1.date))
            if gap_days >= MOOT_INTERVAL_DAYS:
                kinds.add(TWO_WEEKS_APART_TEXT)
            elif weekends_apart == 0:
                kinds.add(SAME_WEEKEND_TEXT)
            else:
                kinds.add(CONSECUTIVE_WEEKENDS_TEXT)

    options = tuple(
        o
        for o in (SAME_WEEKEND_TEXT, CONSECUTIVE_WEEKENDS_TEXT, TWO_WEEKS_APART_TEXT)
        if o in kinds
    )
    if len(options) < 2:
        return ()
    return (*options, NO_AVAILABILITY_TEXT)


def _has_deep_dive(data: PeriodData) -> bool:
    """Check if any event is a deep dive session."""
    return any(event.session_type == SessionType.DEEP_DIVE for event in data.events)


def build_form_items(data: PeriodData) -> list[FormItem]:
    """Return the questions of the availability form for this period, in form order."""
    items = []

    items.append(FormItem(title="Name", kind="text", required=True, help_text=NAME_HELP))
    items.append(
        FormItem(
            title="Primary Role",
            kind="radio",
            options=ROLE_OPTIONS,
            required=True,
            help_text=PRIMARY_ROLE_HELP,
        )
    )
    items.append(
        FormItem(
            title="Secondary Role",
            kind="radio",
            options=tuple(SWITCH_PREFERENCE_TEXT.values()),
            required=False,
            help_text=SECONDARY_ROLE_HELP,
        )
    )

    availability_options = tuple(event_name(event, with_end=True) for event in data.events)
    items.append(
        FormItem(
            title="Availability",
            kind="checkbox",
            options=availability_options,
            required=False,
            help_text=AVAILABILITY_HELP,
        )
    )

    if len(data.events) > 1:
        max_sessions_options = (
            NO_AVAILABILITY_TEXT,
            *(str(i) for i in range(1, len(data.events) + 1)),
        )
        items.append(
            FormItem(
                title="Max Sessions",
                kind="radio",
                options=max_sessions_options,
                required=True,
                help_text=MAX_SESSIONS_HELP,
            )
        )

    spacing_options = _spacing_options(data)
    if spacing_options:
        items.append(
            FormItem(
                title="Session Spacing Preference",
                kind="radio",
                options=spacing_options,
                required=True,
                help_text=SPACING_HELP,
            )
        )

    if data.topics:
        items.append(
            FormItem(
                title="Deep Dive Topics",
                kind="checkbox",
                options=tuple(data.topics),
                required=False,
                help_text=DEEP_DIVE_TOPICS_HELP,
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
                help_text=_future_topics_help(data.future_topics.max_votes),
            )
        )

    if not _has_deep_dive(data):
        items.append(
            FormItem(
                title="Partnership Preference",
                kind="text",
                required=False,
                help_text=PARTNERSHIP_HELP,
            )
        )

    items.append(
        FormItem(
            title="Future Topic Suggestions",
            kind="paragraph",
            required=False,
            help_text=TOPIC_SUGGESTIONS_HELP,
        )
    )
    items.append(
        FormItem(
            title="Questions or Comments",
            kind="paragraph",
            required=False,
            help_text=COMMENTS_HELP,
        )
    )

    return items
