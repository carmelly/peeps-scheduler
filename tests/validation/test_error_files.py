"""A validation error names the files that failed, never a guessed one."""

import json
from pathlib import Path
import pytest
from peeps_scheduler.validation import FileValidationError
from peeps_scheduler.validation.period import load_and_validate_period

MEMBERS_HEADER = (
    "id,Name,Display Name,Email Address,Role,Index,Priority,Total Attended,Active,Date Joined\n"
)
MEMBERS = (
    "1,Alice Alpha,Alice,alice@test.com,follower,0,3,0,TRUE,1/1/2020\n"
    "2,Bob Beta,Bob,bob@test.com,leader,1,3,1,TRUE,1/2/2020\n"
)
RESPONSES_HEADER = (
    "Timestamp,Name,Display Name,Email Address,Primary Role,Secondary Role,Max Sessions,"
    "Availability,Min Interval Days,Deep Dive Topics\n"
)
RESPONSES = (
    "1/1/2020 12:00:00,Alice Alpha,Alice,alice@test.com,Follower,,2,Saturday January 4 - 1pm,0,\n"
    "1/1/2020 12:15:00,Bob Beta,Bob,bob@test.com,Leader,,1,Saturday January 4 - 1pm,0,\n"
)
UNKNOWN_ROSTER_EVENT = {
    "id": 4,
    "date": "2020-01-04 13:00",
    "duration_minutes": 120,
    "attendees": [{"id": 99, "name": "Alice", "role": "follower"}],
}


def write_period(tmp_path, members=MEMBERS, responses=RESPONSES, config=None, **json_files):
    (tmp_path / "members.csv").write_text(MEMBERS_HEADER + members)
    (tmp_path / "responses.csv").write_text(RESPONSES_HEADER + responses)
    if config is not None:
        (tmp_path / "period_config.json").write_text(json.dumps(config))
    for name, content in json_files.items():
        (tmp_path / f"{name}.json").write_text(json.dumps(content))
    return tmp_path


def load_error(period_dir):
    with pytest.raises(FileValidationError) as exc_info:
        load_and_validate_period(str(period_dir), 2020)
    return exc_info.value


def test_a_valid_period_loads(tmp_path):
    load_and_validate_period(str(write_period(tmp_path)), 2020)


def named_files(error):
    return {Path(path).name for path in error.file_path.split(", ")}


@pytest.mark.parametrize(
    ("period", "file_name"),
    [
        pytest.param({"members": MEMBERS.replace("leader", "pilot")}, "members.csv", id="members"),
        pytest.param({"results": {"events": "not a list"}}, "results.json", id="results"),
        pytest.param(
            {"actual_attendance": {"valid_events": "not a list"}},
            "actual_attendance.json",
            id="attendance",
        ),
    ],
)
def test_a_field_error_names_the_file_of_the_field(tmp_path, period, file_name):
    error = load_error(write_period(tmp_path, **period))

    assert isinstance(error, FileValidationError)
    assert named_files(error) == {file_name}


@pytest.mark.parametrize(
    ("period", "files", "message"),
    [
        pytest.param(
            {"members": MEMBERS.replace("bob@test.com", "robert@test.com")},
            {"responses.csv", "members.csv"},
            "response email not found",
            id="response-from-unknown-member",
        ),
        pytest.param(
            {
                "config": {
                    "partnership_requests": [{"requester_email": "x@t.com", "target_emails": []}]
                }
            },
            {"period_config.json", "members.csv"},
            "requester email not found",
            id="partnership-with-unknown-member",
        ),
        pytest.param(
            {"responses": RESPONSES.replace(",0,\n", ",0,Some Topic\n", 1)},
            {"period_config.json", "responses.csv"},
            "topics missing from period_config.json",
            id="topic-votes-without-topic-list",
        ),
        pytest.param(
            {"actual_attendance": {"valid_events": [UNKNOWN_ROSTER_EVENT]}},
            {"members.csv", "actual_attendance.json"},
            "roster id not found",
            id="roster-error-in-attendance-only",
        ),
        pytest.param(
            {
                "results": {
                    "valid_events": [{**UNKNOWN_ROSTER_EVENT, "alternates": []}],
                    "num_unique_attendees": 1,
                    "system_weight": 10,
                }
            },
            {"members.csv", "results.json"},
            "roster id not found",
            id="roster-error-in-results-only",
        ),
    ],
)
def test_a_cross_file_error_names_the_files_it_compares(tmp_path, period, files, message):
    error = load_error(write_period(tmp_path, **period))

    assert isinstance(error, FileValidationError)
    assert named_files(error) == files
    assert message in str(error)


def test_errors_in_several_files_name_each_file(tmp_path):
    members = MEMBERS.replace("leader", "pilot")
    responses = RESPONSES.replace("Saturday January 4 - 1pm", "not an event")

    error = load_error(write_period(tmp_path, members=members, responses=responses))

    # Errors in several files were a MultiFileValidationError; one type now holds every group.
    files = {Path(file_error.file_path).name for file_error in error.file_errors}
    assert files == {"members.csv", "responses.csv"}
    assert "period_config.json" not in str(error)


def test_every_cross_file_problem_is_reported_with_its_files(tmp_path):
    members = MEMBERS.replace("bob@test.com", "robert@test.com")
    responses = RESPONSES.replace(",0,\n", ",0,Some Topic\n", 1)
    config = {"partnership_requests": [{"requester_email": "x@t.com", "target_emails": []}]}

    error = load_error(write_period(tmp_path, members=members, responses=responses, config=config))

    groups = {
        frozenset(Path(path).name for path in file_error.file_path.split(", ")): str(file_error)
        for file_error in error.file_errors
    }
    assert set(groups) == {
        frozenset({"responses.csv", "members.csv"}),
        frozenset({"period_config.json", "members.csv"}),
        frozenset({"period_config.json", "responses.csv"}),
    }
    assert "response email not found" in groups[frozenset({"responses.csv", "members.csv"})]
    assert "requester email not found" in groups[frozenset({"period_config.json", "members.csv"})]
    assert (
        "topics missing from period_config.json"
        in groups[frozenset({"period_config.json", "responses.csv"})]
    )
