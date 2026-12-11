"""Tests for the file implementations of PeriodLoader and PeriodSaver."""

import csv
import json
import logging
from dataclasses import replace
from datetime import datetime
import pytest
from peeps_scheduler.file_io import PEEPS_CSV_FIELDS
from peeps_scheduler.models import EventSequence, FutureTopics, Role, SessionType
from peeps_scheduler.period_io import (
    FilePeriodLoader,
    FilePeriodSaver,
    PeriodLoader,
    PeriodSaver,
    period_snapshot,
)
from peeps_scheduler.validation.period import load_and_validate_period
from tests.period_io.conftest import PERIOD_SOURCES


class InMemoryPeriodStore:
    """A second, non-file implementation of both protocols."""

    def __init__(self):
        self.periods = {}

    def load(self, period, *, require_responses=True, require_attendance=False):
        return self.periods[period]

    def save_period(self, period, data):
        self.periods[period] = data

    def save_results(self, period, sequence):
        raise NotImplementedError

    def save_updated_members(self, period, peeps):
        raise NotImplementedError


class TestFilePeriodLoader:
    def test_loads_the_period_folder(self, period_root):
        loaded = FilePeriodLoader(period_root).load("2026-06")

        expected = load_and_validate_period(str(period_root / "2026-06"), 2026)
        assert period_snapshot(loaded) == period_snapshot(expected)

    def test_loads_without_responses_when_not_required(self, period_root):
        for name in ("responses.csv", "results.json", "period_config.json"):
            (period_root / "2026-06" / name).unlink()

        loaded = FilePeriodLoader(period_root).load(
            "2026-06", require_responses=False, require_attendance=True
        )

        assert [peep.responded for peep in loaded.peeps] == [False] * 8
        assert [event.id for event in loaded.attendance_events] == [0]

    @pytest.mark.parametrize(
        "period,removed,kwargs",
        [
            ("2026-07", None, {}),
            ("2026-06", "responses.csv", {}),
            ("2026-06", "actual_attendance.json", {"require_attendance": True}),
        ],
    )
    def test_raises_file_not_found_for_missing_parts(self, period_root, period, removed, kwargs):
        if removed:
            (period_root / period / removed).unlink()

        with pytest.raises(FileNotFoundError):
            FilePeriodLoader(period_root).load(period, **kwargs)

    def test_loads_recorded_rosters_above_the_class_cap_with_a_warning(self, period_root, caplog):
        # A 60-minute class allows 3 per role; both files record 4 followers.
        over_cap = {
            "id": 0,
            "date": "2026-06-06 16:00",
            "duration_minutes": 60,
            "attendees": [
                {"id": 1, "name": "Alice", "role": "leader"},
                {"id": 2, "name": "Bob", "role": "follower"},
                {"id": 3, "name": "Cara", "role": "follower"},
                {"id": 4, "name": "Dan", "role": "follower"},
                {"id": 5, "name": "Eve", "role": "follower"},
            ],
        }
        folder = period_root / "2026-06"
        (folder / "actual_attendance.json").write_text(json.dumps({"valid_events": [over_cap]}))
        (folder / "results.json").write_text(
            json.dumps({"valid_events": [{**over_cap, "alternates": []}]})
        )

        with caplog.at_level(logging.WARNING):
            loaded = FilePeriodLoader(period_root).load("2026-06")

        assert [len(e.followers) for e in loaded.results_events] == [4]
        assert [len(e.followers) for e in loaded.attendance_events] == [4]
        warnings = [r.getMessage() for r in caplog.records if "class cap" in r.getMessage()]
        assert warnings == [
            (
                "2026-06 results.json: event 0 on 2026-06-06 16:00 has 4 followers, "
                "above the class cap of 3; loaded as recorded"
            ),
            (
                "2026-06 actual_attendance.json: event 0 on 2026-06-06 16:00 has 4 followers, "
                "above the class cap of 3; loaded as recorded"
            ),
        ]

    def test_rejects_period_name_without_year(self, period_root):
        (period_root / "spring").mkdir()

        with pytest.raises(ValueError, match="cannot infer year from period 'spring'"):
            FilePeriodLoader(period_root).load("spring")


class TestFilePeriodSaverOutputs:
    def test_save_results_writes_sequence_with_topic_assignments(
        self, tmp_path, peep_factory, event_factory
    ):
        peep = peep_factory(id=1, display_name="Alice")
        event = event_factory(id=1, topic="Topic A")
        event.add_attendee(peep, Role.LEADER)
        sequence = EventSequence([event], [peep])
        sequence.valid_events = [event]

        FilePeriodSaver(tmp_path).save_results("2026-06", sequence)

        written = json.loads((tmp_path / "2026-06" / "results.json").read_text(encoding="utf-8"))
        assert written == {**sequence.to_dict(), "topic_assignments": {"1": "Topic A"}}

    def test_save_results_omits_topic_assignments_without_topics(
        self, tmp_path, peep_factory, event_factory
    ):
        peep = peep_factory(id=1)
        event = event_factory(id=1)
        event.add_attendee(peep, Role.LEADER)
        sequence = EventSequence([event], [peep])
        sequence.valid_events = [event]

        FilePeriodSaver(tmp_path).save_results("2026-06", sequence)

        written = json.loads((tmp_path / "2026-06" / "results.json").read_text(encoding="utf-8"))
        assert written == sequence.to_dict()

    def test_save_updated_members_writes_members_csv_format(self, tmp_path, peep_factory):
        peeps = [
            peep_factory(id=2, full_name="Bob Beta", display_name="Bob", priority=1, index=0),
            peep_factory(id=1, full_name="Alice Alpha", display_name="Alice", index=1),
        ]

        FilePeriodSaver(tmp_path).save_updated_members("2026-06", peeps)

        with (tmp_path / "2026-06" / "members_updated.csv").open(encoding="utf-8") as f:
            reader = csv.DictReader(f)
            rows = list(reader)
        assert reader.fieldnames == PEEPS_CSV_FIELDS
        assert [(row["id"], row["Name"], row["Priority"], row["Index"]) for row in rows] == [
            ("2", "Bob Beta", "1", "0"),
            ("1", "Alice Alpha", "0", "1"),
        ]


class TestFilePeriodSaverPeriod:
    @pytest.mark.parametrize(
        "period,expected_files",
        [
            ("2025-09", {"members.csv", "responses.csv", "period_config.json", "results.json"}),
            (
                "2026-06",
                {
                    "members.csv",
                    "responses.csv",
                    "period_config.json",
                    "results.json",
                    "actual_attendance.json",
                },
            ),
        ],
    )
    def test_save_period_writes_one_file_per_stored_part(
        self, period_root, tmp_path, period, expected_files
    ):
        data = FilePeriodLoader(period_root).load(period)
        target = tmp_path / "target"

        FilePeriodSaver(target).save_period(period, data)

        assert {path.name for path in (target / period).iterdir()} == expected_files

    @pytest.mark.parametrize("period", sorted(PERIOD_SOURCES))
    def test_round_trip_keeps_period_data(self, period_root, tmp_path, period):
        original = FilePeriodLoader(period_root).load(period)
        target = tmp_path / "target"

        FilePeriodSaver(target).save_period(period, original)
        reloaded = FilePeriodLoader(target).load(period)

        assert period_snapshot(reloaded) == period_snapshot(original)

    @pytest.mark.parametrize("period", sorted(PERIOD_SOURCES))
    def test_save_period_writes_results_events_as_a_run_does(self, period_root, tmp_path, period):
        original = FilePeriodLoader(period_root).load(period)
        sequence = EventSequence(original.events, original.peeps)
        sequence.valid_events = list(original.results_events)
        target = tmp_path / "target"

        FilePeriodSaver(target).save_period(period, original)

        written = json.loads((target / period / "results.json").read_text(encoding="utf-8"))
        assert written["valid_events"] == sequence.to_dict()["valid_events"]
        assert any("[alt:" in event["leaders_string"] for event in written["valid_events"])

    def test_loads_only_the_run_metrics_that_the_file_has(self, period_root):
        partial = FilePeriodLoader(period_root).load("2026-06")
        full = FilePeriodLoader(period_root).load("2025-09")

        assert partial.results_metrics == {"num_unique_attendees": 5, "priority_fulfilled": 9}
        assert full.results_metrics == {
            "num_unique_attendees": 24,
            "priority_fulfilled": 1,
            "partnerships_fulfilled": 0,
            "mutual_unique_fulfilled": 0,
            "mutual_repeat_fulfilled": 0,
            "one_sided_fulfilled": 0,
            "system_weight": 29,
            "normalized_utilization": 94.44,
        }

    def test_a_hand_made_schedule_has_no_metrics(self, period_root, tmp_path):
        path = period_root / "2026-06" / "results.json"
        events = json.loads(path.read_text(encoding="utf-8"))["valid_events"]
        path.write_text(json.dumps({"valid_events": events}), encoding="utf-8")
        original = FilePeriodLoader(period_root).load("2026-06")
        target = tmp_path / "target"

        FilePeriodSaver(target).save_period("2026-06", original)

        written = json.loads((target / "2026-06" / "results.json").read_text(encoding="utf-8"))
        assert original.results_metrics is None
        assert set(written) == {"valid_events"}
        assert FilePeriodLoader(target).load("2026-06").results_metrics is None

    @pytest.mark.parametrize("period", sorted(PERIOD_SOURCES))
    def test_save_period_writes_the_run_metrics_back(self, period_root, tmp_path, period):
        original = FilePeriodLoader(period_root).load(period)
        target = tmp_path / "target"

        FilePeriodSaver(target).save_period(period, original)

        written = json.loads((target / period / "results.json").read_text(encoding="utf-8"))
        assert {key: written[key] for key in written if key != "valid_events"} == (
            original.results_metrics
        )
        assert FilePeriodLoader(target).load(period).results_metrics == original.results_metrics

    def test_round_trip_keeps_the_time_of_each_response(self, period_root, tmp_path):
        original = FilePeriodLoader(period_root).load("2026-06")
        target = tmp_path / "target"

        FilePeriodSaver(target).save_period("2026-06", original)
        reloaded = FilePeriodLoader(target).load("2026-06")

        times = {peep.email: peep.responded_at for peep in reloaded.peeps if peep.responded}
        assert times["alice@test.com"] == datetime(2026, 5, 20, 10, 0, 0)
        assert times["bob@test.com"] == datetime(2026, 5, 20, 11, 0, 0)
        assert {peep.responded_at for peep in reloaded.peeps if not peep.responded} == {None}
        with (target / "2026-06" / "responses.csv").open(newline="", encoding="utf-8") as f:
            written = {row["Email Address"]: row["Timestamp"] for row in csv.DictReader(f)}
        assert written["alice@test.com"] == "05/20/2026 10:00:00"

    def test_round_trip_keeps_an_event_no_response_chose(self, period_root, tmp_path):
        original = FilePeriodLoader(period_root).load("2026-06")
        for peep in original.peeps:
            peep.availability = [event for event in peep.availability if event.id != 1]
        original = replace(original, cancelled_member_availability=[])
        target = tmp_path / "target"

        FilePeriodSaver(target).save_period("2026-06", original)
        reloaded = FilePeriodLoader(target).load("2026-06")

        assert [event.id for event in reloaded.events] == [0, 1, 2, 3]
        assert period_snapshot(reloaded) == period_snapshot(original)

    def test_loader_puts_the_session_type_on_each_typed_event(self, period_root):
        loaded = FilePeriodLoader(period_root).load("2026-06")

        types = {(event.date.month, event.date.day): event.session_type for event in loaded.events}
        assert types == {
            (6, 6): SessionType.SPOTLIGHT,
            (6, 12): None,
            (6, 13): SessionType.DEEP_DIVE,
            (6, 20): None,
        }

    def test_round_trip_keeps_the_session_type_of_each_event(self, period_root, tmp_path):
        original = FilePeriodLoader(period_root).load("2026-06")
        target = tmp_path / "target"

        FilePeriodSaver(target).save_period("2026-06", original)
        reloaded = FilePeriodLoader(target).load("2026-06")

        assert period_snapshot(reloaded) == period_snapshot(original)
        assert [event.session_type for event in reloaded.events] == [
            event.session_type for event in original.events
        ]
        config = json.loads((target / "2026-06" / "period_config.json").read_text())
        assert config["session_types"] == {
            "Saturday June 6 - 4pm": "spotlight",
            "Saturday June 13 - 4pm": "deep_dive",
        }

    def test_save_period_writes_no_session_types_for_an_untyped_period(self, period_root, tmp_path):
        original = FilePeriodLoader(period_root).load("2026-06")
        for event in original.events:
            event.session_type = None
        target = tmp_path / "target"

        FilePeriodSaver(target).save_period("2026-06", original)

        config = json.loads((target / "2026-06" / "period_config.json").read_text())
        assert "session_types" not in config
        assert set(config) >= {"events"}
        reloaded = FilePeriodLoader(target).load("2026-06")
        assert {event.session_type for event in reloaded.events} == {None}

    def _with_config(self, period_root, **keys):
        """Add keys to the period_config.json of the fixture copy and return its root."""
        config_path = period_root / "2026-06" / "period_config.json"
        config = json.loads(config_path.read_text())
        config.update(keys)
        config_path.write_text(json.dumps(config))
        return period_root

    FIXTURE_EVENTS = (
        "Saturday June 6th - 4pm to 5:30pm",
        "Friday June 12th - 5pm to 6:30pm",
        "Saturday June 13th - 4pm to 6pm",
        "Saturday June 20th - 4pm to 5:30pm",
    )

    def test_loader_builds_the_events_from_the_config_list(self, period_root):
        extra = "Saturday June 27th - 4pm to 5:30pm"
        root = self._with_config(period_root, events=[extra, *self.FIXTURE_EVENTS])

        loaded = FilePeriodLoader(root).load("2026-06")

        assert [event.id for event in loaded.events] == [0, 1, 2, 3, 4]
        assert [event.date.day for event in loaded.events] == [27, 6, 12, 13, 20]
        assert [event.duration_minutes for event in loaded.events] == [90, 90, 90, 120, 90]
        assert loaded.events[3].session_type == SessionType.DEEP_DIVE

    def test_save_period_writes_the_events_and_no_event_rows(self, period_root, tmp_path):
        original = FilePeriodLoader(period_root).load("2026-06")
        target = tmp_path / "target"

        FilePeriodSaver(target).save_period("2026-06", original)

        config = json.loads((target / "2026-06" / "period_config.json").read_text())
        assert config["events"] == [
            "Saturday June 6 - 4pm to 5:30pm",
            "Friday June 12 - 5pm to 6:30pm",
            "Saturday June 13 - 4pm to 6pm",
            "Saturday June 20 - 4pm to 5:30pm",
        ]
        with (target / "2026-06" / "responses.csv").open(newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            rows = list(reader)
        assert "Event Duration" not in reader.fieldnames
        assert not any(row["Name"].startswith("Event:") for row in rows)

    def test_loader_reads_the_future_topics(self, period_root):
        root = self._with_config(
            period_root, future_topics={"options": ["Dips", "Paneling"], "max_votes": 1}
        )

        loaded = FilePeriodLoader(root).load("2026-06")

        assert loaded.future_topics == FutureTopics(options=["Dips", "Paneling"], max_votes=1)

    def test_a_period_without_a_vote_has_no_future_topics(self, period_root):
        loaded = FilePeriodLoader(period_root).load("2026-06")

        assert loaded.future_topics is None

    def test_round_trip_keeps_the_future_topics(self, period_root, tmp_path):
        root = self._with_config(
            period_root, future_topics={"options": ["Dips", "Paneling"], "max_votes": 2}
        )
        original = FilePeriodLoader(root).load("2026-06")
        target = tmp_path / "target"

        FilePeriodSaver(target).save_period("2026-06", original)
        reloaded = FilePeriodLoader(target).load("2026-06")

        assert period_snapshot(reloaded) == period_snapshot(original)
        config = json.loads((target / "2026-06" / "period_config.json").read_text())
        assert config["future_topics"] == {"options": ["Dips", "Paneling"], "max_votes": 2}

    def test_save_period_writes_no_future_topics_without_a_vote(self, period_root, tmp_path):
        original = FilePeriodLoader(period_root).load("2026-06")
        target = tmp_path / "target"

        FilePeriodSaver(target).save_period("2026-06", original)

        config = json.loads((target / "2026-06" / "period_config.json").read_text())
        assert "future_topics" not in config

    def test_save_period_over_the_same_period_succeeds(self, period_root, tmp_path):
        original = FilePeriodLoader(period_root).load("2026-06")
        saver = FilePeriodSaver(tmp_path / "target")

        saver.save_period("2026-06", original)
        saver.save_period("2026-06", original)
        reloaded = FilePeriodLoader(tmp_path / "target").load("2026-06")

        assert period_snapshot(reloaded) == period_snapshot(original)

    def test_save_period_refuses_to_leave_stale_files(self, period_root, tmp_path):
        target = tmp_path / "target"
        fuller = FilePeriodLoader(period_root).load("2026-06")
        FilePeriodSaver(target).save_period("2026-06", fuller)
        before = {path.name: path.read_bytes() for path in (target / "2026-06").iterdir()}
        sparser = FilePeriodLoader(period_root).load("2026-06")
        for peep in sparser.peeps:
            peep.topic_votes = []
        for event in sparser.events:
            event.session_type = None
        sparser = replace(
            sparser,
            results_events=[],
            attendance_events=[],
            cancelled_events=[],
            cancelled_member_availability=[],
            partnership_requests=[],
            topics=[],
        )

        with pytest.raises(FileExistsError) as exc_info:
            FilePeriodSaver(target).save_period("2026-06", sparser)

        message = str(exc_info.value)
        for name in ("results.json", "actual_attendance.json"):
            assert name in message
        after = {path.name: path.read_bytes() for path in (target / "2026-06").iterdir()}
        assert after == before
        reloaded = FilePeriodLoader(target).load("2026-06")
        assert period_snapshot(reloaded) == period_snapshot(fuller)

    @pytest.mark.xfail(
        strict=True,
        reason=(
            "Peep.role holds the response's primary role, so save_period writes it as the "
            "member role; PeriodData keeps no separate member role"
        ),
    )
    def test_save_period_keeps_the_member_role(self, period_root, tmp_path):
        # Member 3 is a leader in members.csv and answered the form as a follower.
        data = FilePeriodLoader(period_root).load("2026-06")

        FilePeriodSaver(tmp_path).save_period("2026-06", data)

        with (tmp_path / "2026-06" / "members.csv").open(encoding="utf-8") as f:
            roles = {row["id"]: row["Role"].lower() for row in csv.DictReader(f)}
        assert roles["3"] == "leader"

    def test_file_store_pairs_with_another_store(self, period_root, tmp_path):
        memory = InMemoryPeriodStore()
        target = tmp_path / "target"
        file_loader: PeriodLoader = FilePeriodLoader(period_root)
        file_saver: PeriodSaver = FilePeriodSaver(target)

        memory.save_period("2026-06", file_loader.load("2026-06"))
        file_saver.save_period("2026-06", memory.load("2026-06"))

        reloaded = FilePeriodLoader(target).load("2026-06")
        original = FilePeriodLoader(period_root).load("2026-06")
        assert period_snapshot(reloaded) == period_snapshot(original)
