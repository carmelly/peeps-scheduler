"""Tests for the availability form template."""

from dataclasses import replace
from datetime import datetime
import pytest
from peeps_scheduler.form_template import FormItem, build_form_items
from peeps_scheduler.models import FutureTopics, SessionType
from peeps_scheduler.period_io.files import RESPONSES_CSV_FIELDS
from peeps_scheduler.validation.parsers import SWITCH_PREFERENCE_TEXT
from peeps_scheduler.validation.period import PeriodData

pytestmark = pytest.mark.unit

BASE_TITLES = [
    "Name",
    "Primary Role",
    "Secondary Role",
    "Availability",
    "Future Topic Suggestions",
    "Questions or Comments",
]


@pytest.fixture
def period(event_factory):
    """Two spotlight events a week apart, no topics, no vote."""
    events = [
        event_factory(id=0, date=datetime(2026, 6, 6, 16, 0), duration_minutes=90),
        event_factory(id=1, date=datetime(2026, 6, 13, 16, 0), duration_minutes=90),
    ]
    return PeriodData(peeps=[], events=events)


def titles(items: list[FormItem]) -> list[str]:
    return [item.title for item in items]


def item(items: list[FormItem], title: str) -> FormItem:
    return next(i for i in items if i.title == title)


class TestBaseItems:
    def test_base_items_in_form_order(self, period):
        items = build_form_items(period)

        assert titles(items) == [
            "Name",
            "Primary Role",
            "Secondary Role",
            "Max Sessions",
            "Availability",
            "Session Spacing Preference",
            "Partnership Preference",
            "Future Topic Suggestions",
            "Questions or Comments",
        ]

    def test_the_questions_the_parser_reads_keep_their_column_titles(self, period):
        items = build_form_items(period)

        parser_titles = {"Name", "Primary Role", "Secondary Role", "Max Sessions", "Availability"}
        assert parser_titles <= set(titles(items))
        assert parser_titles <= set(RESPONSES_CSV_FIELDS)

    def test_name_and_roles(self, period):
        items = build_form_items(period)

        assert item(items, "Name") == FormItem(title="Name", kind="text", required=True)
        assert item(items, "Primary Role") == FormItem(
            title="Primary Role", kind="radio", options=("Leader", "Follower"), required=True
        )
        secondary = item(items, "Secondary Role")
        assert secondary.kind == "radio"
        assert secondary.required is False
        assert secondary.options == tuple(SWITCH_PREFERENCE_TEXT.values())

    def test_availability_lists_the_events_with_end_times_in_order(self, period):
        items = build_form_items(period)

        availability = item(items, "Availability")
        assert availability.kind == "checkbox"
        assert availability.required is False
        assert availability.options == (
            "Saturday June 6 - 4pm to 5:30pm",
            "Saturday June 13 - 4pm to 5:30pm",
        )

    def test_free_text_questions_are_optional_paragraphs(self, period):
        items = build_form_items(period)

        for title in (
            "Partnership Preference",
            "Future Topic Suggestions",
            "Questions or Comments",
        ):
            assert item(items, title).kind == "paragraph", title
            assert item(items, title).required is False, title


class TestConditionalItems:
    def test_max_sessions_counts_up_to_the_number_of_events(self, period, event_factory):
        three = replace(
            period,
            events=[
                *period.events,
                event_factory(id=2, date=datetime(2026, 6, 20, 16, 0), duration_minutes=90),
            ],
        )

        items = build_form_items(three)

        assert item(items, "Max Sessions") == FormItem(
            title="Max Sessions", kind="dropdown", options=("0", "1", "2", "3"), required=True
        )

    def test_one_event_has_no_max_sessions_and_no_spacing(self, period):
        one = replace(period, events=period.events[:1])

        items = build_form_items(one)

        assert "Max Sessions" not in titles(items)
        assert "Session Spacing Preference" not in titles(items)

    def test_spacing_question_only_when_events_are_less_than_two_weeks_apart(
        self, period, event_factory
    ):
        close = build_form_items(period)
        far = build_form_items(
            replace(
                period,
                events=[
                    period.events[0],
                    event_factory(id=1, date=datetime(2026, 6, 20, 16, 0), duration_minutes=90),
                ],
            )
        )

        spacing = item(close, "Session Spacing Preference")
        assert spacing.kind == "radio"
        assert spacing.required is True
        assert spacing.options == (
            "Same weekend (e.g., Friday + Saturday)",
            "Consecutive weekends (e.g., Saturday + the next Friday)",
            "At least 2 weeks between sessions",
            "N/A (no availability)",
        )
        assert "Session Spacing Preference" not in titles(far)

    def test_deep_dive_topics_only_with_topics(self, period):
        without = build_form_items(period)
        with_topics = build_form_items(replace(period, topics=["Dips", "Paneling vs contra body"]))

        assert "Deep Dive Topics" not in titles(without)
        topics = item(with_topics, "Deep Dive Topics")
        assert topics.kind == "checkbox"
        assert topics.options == ("Dips", "Paneling vs contra body")
        assert topics.required is False
        assert "Deep Dive Topics" in RESPONSES_CSV_FIELDS

    def test_future_topics_vote_is_capped(self, period):
        vote = FutureTopics(options=["Spins", "Dips", "Paneling"], max_votes=2)

        items = build_form_items(replace(period, future_topics=vote))

        future = item(items, "Future Deep Dive Topics")
        assert future.kind == "checkbox"
        assert future.options == ("Spins", "Dips", "Paneling")
        assert future.max_select == 2
        assert future.required is False
        assert "Future Deep Dive Topics" not in titles(build_form_items(period))

    def test_partnership_preference_only_without_a_deep_dive(self, period):
        period.events[1].session_type = SessionType.DEEP_DIVE

        items = build_form_items(period)

        assert "Partnership Preference" not in titles(items)

    def test_topic_questions_come_after_availability_and_before_the_free_text(self, period):
        vote = FutureTopics(options=["Spins", "Dips"], max_votes=1)
        data = replace(period, topics=["Dips"], future_topics=vote)

        order = titles(build_form_items(data))

        assert order.index("Availability") < order.index("Deep Dive Topics")
        assert order.index("Deep Dive Topics") < order.index("Future Deep Dive Topics")
        assert order.index("Future Deep Dive Topics") < order.index("Future Topic Suggestions")
