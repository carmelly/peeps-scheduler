"""Tests for the run and apply-results commands: they load and save through the interfaces."""

import shutil
import pytest
from peeps_scheduler import main as main_module
from peeps_scheduler.data_manager import DataManager
from peeps_scheduler.models import Role
from peeps_scheduler.validation.period import PeriodData
from tests.fakes import RecordingPeriodSaver, StaticPeriodLoader
from tests.period_io.conftest import FIXTURES


def _schedulable_period(peep_factory, event_factory):
    event = event_factory(id=0, duration_minutes=90)
    peeps = [
        peep_factory(id=i, role=role, availability=[event], index=i)
        for i, role in enumerate([Role.LEADER] * 4 + [Role.FOLLOWER] * 4, start=1)
    ]
    return PeriodData(peeps=peeps, events=[event])


def test_run_schedule_loads_the_period_and_saves_the_sequence(peep_factory, event_factory):
    loader = StaticPeriodLoader(_schedulable_period(peep_factory, event_factory))
    saver = RecordingPeriodSaver()

    main_module.run_schedule("2026-06", loader, saver, max_events=7)

    assert loader.calls == [("2026-06", True, False)]
    assert [call[:2] for call in saver.calls] == [("save_results", "2026-06")]


def test_apply_results_loads_attendance_and_saves_members(peep_factory, event_factory):
    peep = peep_factory(id=1)
    event = event_factory(id=0)
    event.add_attendee(peep, Role.LEADER)
    loader = StaticPeriodLoader(PeriodData(peeps=[peep], events=[], attendance_events=[event]))
    saver = RecordingPeriodSaver()

    main_module.apply_results("2026-06", loader, saver)

    assert loader.calls == [("2026-06", False, True)]
    assert saver.calls == [("save_updated_members", "2026-06", [peep])]


@pytest.mark.parametrize(
    "command",
    [
        lambda loader, saver: main_module.run_schedule("2026-06", loader, saver, max_events=7),
        lambda loader, saver: main_module.apply_results("2026-06", loader, saver),
    ],
    ids=["run", "apply-results"],
)
def test_commands_exit_when_the_period_cannot_load(command):
    loader = StaticPeriodLoader(error=FileNotFoundError("Required file not found: members.csv"))
    saver = RecordingPeriodSaver()

    with pytest.raises(SystemExit) as exc_info:
        command(loader, saver)

    assert exc_info.value.code == 1
    assert saver.calls == []


def test_apply_results_command_uses_the_period_folders(tmp_path, monkeypatch):
    data_manager = DataManager(submodule_root=tmp_path)
    shutil.copytree(FIXTURES / "2026-06", data_manager.get_period_path("2026-06"))
    monkeypatch.setattr(main_module, "get_data_manager", lambda: data_manager)
    monkeypatch.setattr(
        main_module.sys, "argv", ["peeps", "apply-results", "--period-folder", "2026-06"]
    )

    main_module.main()

    assert (data_manager.get_period_path("2026-06") / "members_updated.csv").is_file()
