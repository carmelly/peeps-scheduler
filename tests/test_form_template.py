"""Tests for the availability form template."""

from dataclasses import replace
from datetime import datetime
import pytest
from peeps_scheduler.form_template import FormItem, build_form_items
from peeps_scheduler.models import FutureTopics, SessionType
from peeps_scheduler.period_io.files import RESPONSES_CSV_FIELDS
from peeps_scheduler.validation.parsers import SPACING_INTERVAL_DAYS, SWITCH_PREFERENCE_TEXT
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
            "Availability",
            "Max Sessions",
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

        name = item(items, "Name")
        assert (name.kind, name.required) == ("text", True)
        primary = item(items, "Primary Role")
        assert (primary.kind, primary.options, primary.required) == (
            "radio",
            ("Leader", "Follower"),
            True,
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

    def test_free_text_questions_are_optional(self, period):
        items = build_form_items(period)

        kinds = {
            "Partnership Preference": "text",
            "Future Topic Suggestions": "paragraph",
            "Questions or Comments": "paragraph",
        }
        for title, kind in kinds.items():
            assert item(items, title).kind == kind, title
            assert item(items, title).required is False, title

    def test_every_question_has_help_text(self, period, event_factory):
        events = [
            event_factory(id=i, date=datetime(2026, 6, d, 16, 0), duration_minutes=90)
            for i, d in enumerate((5, 6, 13, 27))
        ]
        everything = replace(
            period,
            events=events,
            topics=["Spins"],
            future_topics=FutureTopics(options=["A", "B"], max_votes=1),
        )

        items = build_form_items(everything)

        assert {"Max Sessions", "Session Spacing Preference", "Deep Dive Topics"} <= set(
            titles(items)
        )
        for i in items:
            assert i.help_text.strip(), i.title

    def test_help_texts_copied_from_the_current_form(self, period):
        items = build_form_items(period)

        assert item(items, "Name").help_text == (
            "Enter your full name as you would like it to appear on the attendance list."
        )
        assert item(items, "Primary Role").help_text == (
            "Choose the role you would like to focus on this month."
        )
        assert "Assume two hours maximum class time" in item(items, "Availability").help_text
        assert "No availability this month?" in item(items, "Availability").help_text

    def test_deep_dive_topics_help_says_the_votes_are_for_this_months_sessions(self, period):
        items = build_form_items(replace(period, topics=["Spins"]))

        assert item(items, "Deep Dive Topics").help_text == (
            "Choose the topics you are most interested in learning this month. "
            "Your votes help choose the topic of each session you are scheduled in."
        )
        assert item(items, "Max Sessions").help_text == (
            "How many times would you like to attend within this time period if there is space?"
        )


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

        max_sessions = item(items, "Max Sessions")
        assert (max_sessions.kind, max_sessions.options, max_sessions.required) == (
            "radio",
            ("N/A (no availability)", "1", "2", "3"),
            True,
        )

    def test_max_sessions_never_offers_more_than_the_events(self, period):
        two = build_form_items(period)

        assert item(two, "Max Sessions").options == ("N/A (no availability)", "1", "2")

    def test_one_event_has_no_max_sessions_and_no_spacing(self, period):
        one = replace(period, events=period.events[:1])

        items = build_form_items(one)

        assert "Max Sessions" not in titles(items)
        assert "Session Spacing Preference" not in titles(items)

    @pytest.mark.parametrize(
        ("dates", "options"),
        [
            # one kind of pair only: nothing to choose between
            ([(6, 6), (6, 13)], None),
            ([(6, 6), (6, 20)], None),
            ([(6, 5), (6, 6)], None),
            # two kinds of pair
            (
                [(6, 6), (6, 13), (6, 20)],
                (
                    "Consecutive weekends (e.g., Saturday + the next Friday)",
                    "At least 2 weeks between sessions",
                    "N/A (no availability)",
                ),
            ),
            (
                [(6, 5), (6, 6), (6, 13)],
                (
                    "Same weekend (e.g., Friday + Saturday)",
                    "Consecutive weekends (e.g., Saturday + the next Friday)",
                    "N/A (no availability)",
                ),
            ),
            # all three kinds
            (
                [(6, 5), (6, 6), (6, 13), (6, 27)],
                (
                    "Same weekend (e.g., Friday + Saturday)",
                    "Consecutive weekends (e.g., Saturday + the next Friday)",
                    "At least 2 weeks between sessions",
                    "N/A (no availability)",
                ),
            ),
        ],
    )
    def test_spacing_options_appear_when_their_kind_of_pair_and_another_exist(
        self, period, event_factory, dates, options
    ):
        events = [
            event_factory(id=i, date=datetime(2026, m, d, 16, 0), duration_minutes=90)
            for i, (m, d) in enumerate(dates)
        ]

        items = build_form_items(replace(period, events=events))

        if options is None:
            assert "Session Spacing Preference" not in titles(items)
            return
        spacing = item(items, "Session Spacing Preference")
        assert spacing.kind == "radio"
        assert spacing.required is True
        assert spacing.options == options

    def test_every_spacing_answer_the_form_offers_has_a_min_interval_days(
        self, period, event_factory
    ):
        events = [
            event_factory(id=i, date=datetime(2026, 6, d, 16, 0), duration_minutes=90)
            for i, d in enumerate((5, 6, 13, 27))
        ]

        spacing = item(
            build_form_items(replace(period, events=events)), "Session Spacing Preference"
        )

        assert set(spacing.options) == set(SPACING_INTERVAL_DAYS)
        assert SPACING_INTERVAL_DAYS == {
            "Same weekend (e.g., Friday + Saturday)": 1,
            "Consecutive weekends (e.g., Saturday + the next Friday)": 6,
            "At least 2 weeks between sessions": 13,
            "N/A (no availability)": 0,
        }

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
