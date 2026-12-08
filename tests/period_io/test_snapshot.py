"""Tests for period_snapshot, the comparable form of a PeriodData."""

from dataclasses import replace
import pytest
from peeps_scheduler.models import Role
from peeps_scheduler.period_io import period_snapshot
from peeps_scheduler.validation.period import load_and_validate_period
from tests.period_io.conftest import FIXTURES


def _load():
    return load_and_validate_period(str(FIXTURES / "2026-06"), 2026)


def test_snapshot_is_equal_for_two_loads_of_the_same_period():
    assert period_snapshot(_load()) == period_snapshot(_load())


def _change_priority(data):
    data.peeps[0].priority += 1


def _drop_availability(data):
    data.peeps[1].availability.pop()


def _change_topic_vote(data):
    data.peeps[0].topic_votes.reverse()


def _change_event_duration(data):
    data.events[0].duration_minutes = 120


def _drop_result_alternate(data):
    event = data.results_events[0]
    event.remove_alternate(event.alt_followers[0], Role.FOLLOWER)


def _drop_attendee(data):
    event = data.attendance_events[0]
    event.demote_attendee_to_alt(event.attendees[-1], Role.FOLLOWER)


def _drop_cancelled_event(data):
    data.cancelled_events.pop()


def _drop_partner_target(data):
    data.partnership_requests[0].target_peeps.pop()


def _drop_topic(data):
    data.topics.pop()


def _change_metric(data):
    data.results_metrics["priority_fulfilled"] += 1


@pytest.mark.parametrize(
    "change",
    [
        _change_priority,
        _drop_availability,
        _change_topic_vote,
        _change_event_duration,
        _drop_result_alternate,
        _drop_attendee,
        _drop_cancelled_event,
        _drop_partner_target,
        _drop_topic,
        _change_metric,
    ],
)
def test_snapshot_differs_when_content_differs(change):
    changed = _load()
    change(changed)

    assert period_snapshot(changed) != period_snapshot(_load())


def test_snapshot_tells_a_hand_made_schedule_from_one_with_metrics():
    without = replace(_load(), results_metrics=None)

    assert period_snapshot(without) != period_snapshot(_load())
    assert period_snapshot(without)["results_metrics"] is None


def test_snapshot_refers_to_peeps_and_events_by_id():
    snapshot = period_snapshot(_load())

    alice = snapshot["peeps"][0]
    assert alice["availability"] == [("event", 0), ("event", 2), ("event", 1)]
    assert snapshot["partnership_requests"] == [
        {"requester": ("peep", 1), "target_peeps": [("peep", 2), ("peep", 3)]}
    ]
    assert snapshot["results_events"][1]["_attendee_order"] == [
        ("peep", 6),
        ("peep", 4),
        ("peep", 3),
    ]
