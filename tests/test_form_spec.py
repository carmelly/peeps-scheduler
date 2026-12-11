"""Tests for form_spec.json, the input of the Apps Script form builder."""

import json
import shutil
from dataclasses import replace
from datetime import datetime
from pathlib import Path
import pytest
from peeps_scheduler import main as main_module
from peeps_scheduler.form_spec import build_form_spec, write_form_spec
from peeps_scheduler.models import FutureTopics
from peeps_scheduler.period_io import FilePeriodLoader
from peeps_scheduler.validation.period import PeriodData
from tests.period_io.conftest import FIXTURES

ITEM_KEYS = {"type", "title", "helpText", "required", "options", "maxSelect"}


@pytest.fixture
def period(event_factory):
    events = [
        event_factory(id=0, date=datetime(2026, 6, 6, 16, 0), duration_minutes=90),
        event_factory(id=1, date=datetime(2026, 6, 13, 16, 0), duration_minutes=90),
    ]
    vote = FutureTopics(options=["Spins", "Dips"], max_votes=1)
    return PeriodData(peeps=[], events=events, future_topics=vote)


@pytest.fixture
def data_root(tmp_path):
    """A data root with the 2026-06 fixture period and a form_defaults.json."""
    root = tmp_path / "original"
    shutil.copytree(FIXTURES / "2026-06", root / "2026-06")
    (root / "form_defaults.json").write_text(json.dumps({"destination_sheet_id": "sheet-123"}))
    return root


class TestBuildFormSpec:
    def test_spec_names_the_month_and_carries_the_settings(self, period):
        spec = build_form_spec(period, "2026-06", "sheet-123")

        assert spec["title"] == "Novice Peeps Availability - June 2026"
        assert isinstance(spec["description"], str)
        assert spec["description"]
        assert spec["collectEmail"] is True
        assert spec["allowResponseEdits"] is True
        assert spec["destinationSheetId"] == "sheet-123"

    def test_items_are_plain_data_with_fixed_keys(self, period):
        spec = build_form_spec(period, "2026-06", "sheet-123")

        assert all(set(item) == ITEM_KEYS for item in spec["items"])
        by_title = {item["title"]: item for item in spec["items"]}
        availability = by_title["Availability"]
        assert availability["helpText"].startswith("Select all dates you can reasonably commit")
        assert availability == {
            "type": "checkbox",
            "title": "Availability",
            "helpText": availability["helpText"],
            "required": False,
            "options": ["Saturday June 6 - 4pm to 5:30pm", "Saturday June 13 - 4pm to 5:30pm"],
            "maxSelect": None,
        }
        assert by_title["Future Deep Dive Topics"]["maxSelect"] == 1
        assert by_title["Name"]["options"] == []
        json.dumps(spec)

    def test_spec_of_the_fixture_period(self, data_root):
        data = FilePeriodLoader(data_root).load("2026-06")

        spec = build_form_spec(data, "2026-06", "sheet-123")

        assert [item["title"] for item in spec["items"]] == [
            "Name",
            "Primary Role",
            "Secondary Role",
            "Availability",
            "Max Sessions",
            "Session Spacing Preference",
            "Deep Dive Topics",
            "Future Topic Suggestions",
            "Questions or Comments",
        ]
        by_title = {item["title"]: item for item in spec["items"]}
        assert by_title["Max Sessions"]["options"] == ["N/A (no availability)", "1", "2", "3", "4"]
        assert by_title["Deep Dive Topics"]["options"] == ["Spins", "Musicality (timing, phrasing)"]


class TestFormDescription:
    def test_description_names_no_instructor_and_has_no_vote_note_without_a_vote(self, period):
        spec = build_form_spec(replace(period, future_topics=None), "2026-06", "sheet-123")

        assert "Leilani" not in spec["description"]
        assert "fairly.\n\nAs always" in spec["description"]
        assert "submit this form even if you have no availability" in spec["description"]
        assert "vote" not in spec["description"]

    def test_description_notes_the_vote_in_a_vote_month(self, period):
        spec = build_form_spec(period, "2026-06", "sheet-123")

        assert period.future_topics is not None
        assert spec["description"].endswith(
            "NOTE: This form also includes a vote on future deep-dive topics. "
            "Please vote even if you have no availability."
        )


class TestWriteFormSpec:
    def test_writes_the_spec_into_the_period_folder(self, data_root):
        written = write_form_spec("2026-06", FilePeriodLoader(data_root), data_root)

        assert written == data_root / "2026-06" / "form_spec.json"
        spec = json.loads(written.read_text(encoding="utf-8"))
        assert spec["destinationSheetId"] == "sheet-123"
        assert spec["title"] == "Novice Peeps Availability - June 2026"

    def test_writes_to_the_given_path_instead(self, data_root, tmp_path):
        out = tmp_path / "elsewhere" / "spec.json"

        written = write_form_spec("2026-06", FilePeriodLoader(data_root), data_root, out=out)

        assert written == out
        assert json.loads(out.read_text(encoding="utf-8"))["collectEmail"] is True

    def test_builds_the_form_before_any_response_exists(self, data_root):
        """The form-build case: a period folder with members and the config, no responses."""
        folder = data_root / "2026-06"
        for name in ("responses.csv", "results.json", "actual_attendance.json"):
            (folder / name).unlink()
        (folder / "period_config.json").write_text(
            json.dumps(
                {
                    "events": [
                        "Saturday June 6th - 4pm to 5:30pm",
                        "Friday June 12th - 5pm to 6:30pm",
                    ],
                    "topics": ["Spins"],
                }
            )
        )

        written = write_form_spec("2026-06", FilePeriodLoader(data_root), data_root)

        by_title = {item["title"]: item for item in json.loads(written.read_text())["items"]}
        assert by_title["Availability"]["options"] == [
            "Saturday June 6 - 4pm to 5:30pm",
            "Friday June 12 - 5pm to 6:30pm",
        ]
        assert by_title["Deep Dive Topics"]["options"] == ["Spins"]

    def test_also_writes_the_spec_as_a_script_file_for_the_apps_script_project(
        self, data_root, tmp_path
    ):
        script_dir = tmp_path / "apps-script"
        script_dir.mkdir()

        write_form_spec(
            "2026-06", FilePeriodLoader(data_root), data_root, apps_script_dir=script_dir
        )

        text = (script_dir / "form_spec.js").read_text(encoding="utf-8")
        assert text.startswith("const FORM_SPEC = ")
        assert text.endswith(";\n")
        spec = json.loads(text[len("const FORM_SPEC = ") : -2])
        assert spec["title"] == "Novice Peeps Availability - June 2026"

    def test_skips_the_script_file_when_the_project_folder_is_absent(self, data_root, tmp_path):
        missing = tmp_path / "no-such-dir"

        written = write_form_spec(
            "2026-06", FilePeriodLoader(data_root), data_root, apps_script_dir=missing
        )

        assert written.exists()
        assert not missing.exists()

    def test_missing_defaults_file_raises(self, data_root):
        (data_root / "form_defaults.json").unlink()

        with pytest.raises(FileNotFoundError, match=r"form_defaults.json .* destination_sheet_id"):
            write_form_spec("2026-06", FilePeriodLoader(data_root), data_root)

    def test_sheet_id_argument_replaces_the_default_and_needs_no_defaults_file(self, data_root):
        (data_root / "form_defaults.json").unlink()

        written = write_form_spec(
            "2026-06", FilePeriodLoader(data_root), data_root, sheet_id="test-sheet"
        )

        assert json.loads(written.read_text())["destinationSheetId"] == "test-sheet"

    def test_defaults_without_the_sheet_id_raise(self, data_root):
        (data_root / "form_defaults.json").write_text(json.dumps({}))

        with pytest.raises(ValueError, match=r"form_defaults.json .* destination_sheet_id"):
            write_form_spec("2026-06", FilePeriodLoader(data_root), data_root)


class TestBuildFormCommand:
    def test_build_form_routes_to_write_form_spec(self, monkeypatch, data_root, capsys):
        calls = []

        def fake_write(period, loader, root, out=None, apps_script_dir=None, sheet_id=None):
            calls.append((period, root, out, apps_script_dir, sheet_id))
            return root / period / "form_spec.json"

        monkeypatch.setattr(main_module, "write_form_spec", fake_write)
        monkeypatch.setattr(main_module, "_data_root", lambda: data_root, raising=False)
        monkeypatch.setattr(
            "sys.argv", ["peeps-scheduler", "build-form", "--period-folder", "2026-06"]
        )

        main_module.main()

        assert calls == [("2026-06", data_root, None, Path("scripts/apps-script"), None)]
        assert "form_spec.json" in capsys.readouterr().out

    def test_build_form_passes_the_sheet_id_option(self, monkeypatch, data_root):
        calls = []

        def fake_write(period, loader, root, out=None, apps_script_dir=None, sheet_id=None):
            calls.append(sheet_id)
            return root / period / "form_spec.json"

        monkeypatch.setattr(main_module, "write_form_spec", fake_write)
        monkeypatch.setattr(main_module, "_data_root", lambda: data_root, raising=False)
        monkeypatch.setattr(
            "sys.argv",
            ["peeps-scheduler", "build-form", "--period-folder", "2026-06", "--sheet-id", "abc"],
        )

        main_module.main()

        assert calls == ["abc"]
