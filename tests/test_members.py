import copy
from datetime import date
from unittest.mock import Mock
import pytest
from pydantic import ValidationError
from peeps_scheduler import main as main_module
from peeps_scheduler.file_io import PEEPS_CSV_FIELDS
from peeps_scheduler.members import add_member_to_file, add_member_to_rows
from peeps_scheduler.validation.file_schemas.members_csv import MembersCsvFileSchema


def make_row(member_id, name, priority, index, date_joined="1/8/2020", active="TRUE"):
    first_name = name.split()[0]
    return {
        "id": str(member_id),
        "Name": name,
        "Display Name": first_name,
        "Email Address": f"{first_name.lower()}{member_id}@example.com",
        "Role": "Leader",
        "Index": str(index),
        "Priority": str(priority),
        "Total Attended": "0",
        "Active": active,
        "Date Joined": date_joined,
    }


def make_rows(date_joined="1/8/2020"):
    return [
        make_row(7, "Ann Aaron", 5, 0, date_joined),
        make_row(9, "Bob Baker", 2, 1, date_joined),
        make_row(30, "Cid Cole", 0, 2, date_joined),
        make_row(12, "Dee Dunn", 0, 3, date_joined),
    ]


def add_default(rows, **overrides):
    arguments = {
        "name": "Eve Evans",
        "role": "Follower",
        "email": "eve@example.com",
        "display_name": None,
        "date_joined": date(2026, 11, 14),
        "guest": False,
    }
    arguments.update(overrides)
    return add_member_to_rows(rows, **arguments)


def test_new_member_goes_to_top_of_priority_zero_block_with_next_id_and_renumbered_index():
    result = add_default(make_rows())

    assert [row["id"] for row in result.rows] == ["7", "9", "31", "30", "12"]
    assert [row["Index"] for row in result.rows] == ["0", "1", "2", "3", "4"]
    assert result.new_row is result.rows[2]


def test_new_member_has_default_values():
    result = add_default(make_rows())

    assert result.new_row == {
        "id": "31",
        "Name": "Eve Evans",
        "Display Name": "Eve",
        "Email Address": "eve@example.com",
        "Role": "Follower",
        "Index": "2",
        "Priority": "0",
        "Total Attended": "0",
        "Active": "TRUE",
        "Date Joined": "11/14/2026",
    }


def test_new_member_goes_to_end_when_there_is_no_priority_zero_block():
    rows = [make_row(7, "Ann Aaron", 5, 0), make_row(9, "Bob Baker", 2, 1)]

    result = add_default(rows)

    assert [row["id"] for row in result.rows] == ["7", "9", "10"]
    assert [row["Index"] for row in result.rows] == ["0", "1", "2"]


def test_new_member_goes_to_index_zero_when_everyone_has_priority_zero():
    rows = [make_row(7, "Ann Aaron", 0, 0), make_row(9, "Bob Baker", 0, 1)]

    result = add_default(rows)

    assert [row["id"] for row in result.rows] == ["10", "7", "9"]
    assert [row["Index"] for row in result.rows] == ["0", "1", "2"]


@pytest.mark.parametrize(
    "existing_date,expected_date",
    [
        ("1/8/2020", "11/14/2026"),
        ("2020-01-08", "2026-11-14"),
    ],
)
def test_date_joined_uses_the_date_format_of_the_existing_file(existing_date, expected_date):
    result = add_default(make_rows(existing_date))

    assert result.new_row["Date Joined"] == expected_date


def test_guest_is_inactive_with_blank_email():
    result = add_default(make_rows(), guest=True, email=None)

    assert result.new_row["Active"] == "FALSE"
    assert result.new_row["Email Address"] == ""
    assert result.new_row["id"] == "31"
    assert result.new_row["Index"] == "2"


def make_alex_rows(*display_names_and_surnames):
    rows = []
    for position, (surname, display_name) in enumerate(display_names_and_surnames):
        row = make_row(40 + position, f"Alex {surname}", 0, position)
        row["Display Name"] = display_name
        rows.append(row)
    return rows


def display_names(result):
    return {row["id"]: row["Display Name"] for row in result.rows}


def test_no_first_name_clash_leaves_display_names_alone():
    result = add_default(make_rows())

    assert result.new_row["Display Name"] == "Eve"
    assert result.renamed == []
    assert [row["Display Name"] for row in result.rows if row is not result.new_row] == [
        "Ann",
        "Bob",
        "Cid",
        "Dee",
    ]


def test_existing_member_with_blank_display_name_does_not_clash():
    rows = make_alex_rows(("Moss", ""))

    result = add_default(rows, name="Alex Kim")

    assert result.new_row["Display Name"] == "Alex"
    assert display_names(result)["40"] == ""
    assert result.renamed == []


def test_first_name_clash_gives_last_initials_to_new_and_existing_member():
    rows = make_alex_rows(("Moss", "Alex"))

    result = add_default(rows, name="Alex Kim")

    assert result.new_row["Display Name"] == "Alex K."
    assert display_names(result)["40"] == "Alex M."
    assert result.renamed == [("40", "Alex", "Alex M.")]


def test_first_name_clash_renames_every_existing_member_with_that_first_name():
    rows = make_alex_rows(("Moss", "Alex"), ("Park", "Alex"))

    result = add_default(rows, name="Alex Kim")

    assert display_names(result)["40"] == "Alex M."
    assert display_names(result)["41"] == "Alex P."
    assert result.new_row["Display Name"] == "Alex K."
    assert result.renamed == [("40", "Alex", "Alex M."), ("41", "Alex", "Alex P.")]


def test_existing_member_with_initial_keeps_display_name_while_new_member_gets_initial():
    rows = make_alex_rows(("Moss", "Alex M."))

    result = add_default(rows, name="Alex Kim")

    assert result.new_row["Display Name"] == "Alex K."
    assert display_names(result)["40"] == "Alex M."
    assert result.renamed == []


def test_equal_last_initials_raise_and_ask_for_an_explicit_display_name():
    rows = make_alex_rows(("Moss", "Alex"))

    with pytest.raises(ValueError, match="pass an explicit display name"):
        add_default(rows, name="Alex Mills")


def test_explicit_display_name_is_used_as_given_and_renames_nobody():
    rows = make_alex_rows(("Moss", "Alex"))

    result = add_default(rows, name="Alex Kim", display_name="Kimmy")

    assert result.new_row["Display Name"] == "Kimmy"
    assert display_names(result)["40"] == "Alex"
    assert result.renamed == []


@pytest.mark.parametrize(
    "overrides,expected_message",
    [
        ({"name": "ann aaron", "display_name": "Annie"}, "duplicate name"),
        ({"email": "ann7@example.com"}, "duplicate email"),
        ({"email": None}, "active members must have an email address"),
    ],
)
def test_invalid_result_is_rejected_with_the_members_validator_error(overrides, expected_message):
    with pytest.raises(ValidationError) as exc_info:
        add_default(make_rows(), **overrides)

    errors = exc_info.value.errors()
    assert len(errors) == 1
    assert expected_message in errors[0]["msg"]


def test_rejected_member_leaves_the_input_rows_unchanged():
    rows = make_rows()
    rows_before = copy.deepcopy(rows)

    with pytest.raises(ValidationError):
        add_default(rows, name="Ann Aaron", display_name="Annie")

    assert rows == rows_before


def test_result_rows_pass_the_members_schema_for_member_and_guest():
    member_rows = add_default(make_rows()).rows
    guest_rows = add_default(make_rows(), guest=True, email=None).rows

    member_schema = MembersCsvFileSchema.model_validate(member_rows)
    guest_schema = MembersCsvFileSchema.model_validate(guest_rows)

    assert len(member_schema.root) == 5
    assert member_schema.root[2].active is True
    assert len(guest_schema.root) == 5
    assert guest_schema.root[2].active is False
    assert guest_schema.root[2].email_address is None


MEMBERS_TEXT = """\
id,Name,Display Name,Email Address,Role,Index,Priority,Total Attended,Active,Date Joined
7,Ann Aaron,Ann,ann7@example.com,Leader,0,5,0,TRUE,1/8/2020
9,Bob Baker,Bob,bob9@example.com,Leader,1,2,0,TRUE,1/8/2020
30,Cid Cole,Cid,cid30@example.com,Leader,2,0,0,TRUE,1/8/2020
12,Dee Dunn,Dee,dee12@example.com,Leader,3,0,0,TRUE,1/8/2020
"""

MEMBERS_TEXT_WITH_EVE = """\
id,Name,Display Name,Email Address,Role,Index,Priority,Total Attended,Active,Date Joined
7,Ann Aaron,Ann,ann7@example.com,Leader,0,5,0,TRUE,1/8/2020
9,Bob Baker,Bob,bob9@example.com,Leader,1,2,0,TRUE,1/8/2020
31,Eve Evans,Eve,eve@example.com,Follower,2,0,0,TRUE,11/14/2026
30,Cid Cole,Cid,cid30@example.com,Leader,3,0,0,TRUE,1/8/2020
12,Dee Dunn,Dee,dee12@example.com,Leader,4,0,0,TRUE,1/8/2020
"""


def write_members_file(tmp_path, text=MEMBERS_TEXT, line_terminator="\n"):
    path = tmp_path / "members.csv"
    path.write_bytes(text.replace("\n", line_terminator).encode("utf-8"))
    return path


def add_to_file(path, **overrides):
    arguments = {
        "name": "Eve Evans",
        "role": "Follower",
        "email": "eve@example.com",
        "display_name": None,
        "date_joined": date(2026, 11, 14),
        "guest": False,
        "dry_run": False,
    }
    arguments.update(overrides)
    return add_member_to_file(path, **arguments)


@pytest.mark.parametrize("line_terminator", ["\n", "\r\n"])
def test_add_to_file_writes_the_member_keeping_columns_and_line_endings(tmp_path, line_terminator):
    path = write_members_file(tmp_path, line_terminator=line_terminator)

    add_to_file(path)

    expected = MEMBERS_TEXT_WITH_EVE.replace("\n", line_terminator).encode("utf-8")
    assert path.read_bytes() == expected
    assert path.read_text(encoding="utf-8").splitlines()[0] == ",".join(PEEPS_CSV_FIELDS)


def test_dry_run_reports_the_change_and_writes_nothing(tmp_path):
    path = write_members_file(tmp_path)
    before = path.read_bytes()

    report = add_to_file(path, dry_run=True)

    assert path.read_bytes() == before
    assert report == (
        f"Dry run, nothing written. Would add to {path}:\n"
        '  id 31  index 2  Eve Evans  Follower  display "Eve"\n'
        "Renumbered: 2 existing row(s) shifted down"
    )


def test_report_lists_the_new_member_the_renamed_display_names_and_the_shift(tmp_path):
    text = MEMBERS_TEXT.replace(
        "30,Cid Cole,Cid,cid30@example.com", "30,Alex Moss,Alex,alex30@example.com"
    )
    path = write_members_file(tmp_path, text)

    report = add_to_file(path, name="Alex Kim", email="alexk@example.com")

    assert report == (
        f"Added to {path}:\n"
        '  id 31  index 2  Alex Kim  Follower  display "Alex K."\n'
        "Display names changed:\n"
        '  id 30  "Alex" -> "Alex M."\n'
        "Renumbered: 2 existing row(s) shifted down"
    )
    assert "30,Alex Moss,Alex M.,alex30@example.com" in path.read_text(encoding="utf-8")


def test_report_marks_a_guest_and_reports_no_shift_at_the_end_of_the_file(tmp_path):
    path = write_members_file(tmp_path, MEMBERS_TEXT.replace(",0,0,TRUE", ",1,0,TRUE"))

    report = add_to_file(path, guest=True, email=None)

    assert report == (
        f'Added to {path}:\n  id 31  index 4  Eve Evans  Follower  guest  display "Eve"'
    )


def test_invalid_member_raises_and_leaves_the_file_untouched(tmp_path):
    path = write_members_file(tmp_path)
    before = path.read_bytes()

    with pytest.raises(ValidationError):
        add_to_file(path, name="Ann Aaron", display_name="Annie")

    assert path.read_bytes() == before


@pytest.fixture
def cli_members_file(tmp_path, monkeypatch):
    data_manager = Mock()
    data_manager.get_period_path.return_value = tmp_path
    monkeypatch.setattr(main_module, "get_data_manager", lambda: data_manager)
    return write_members_file(tmp_path)


def run_cli(monkeypatch, *arguments):
    monkeypatch.setattr(
        main_module.sys, "argv", ["peeps", "add-member", "--period-folder", "2026-11", *arguments]
    )
    main_module.main()


def test_add_member_command_updates_members_csv_and_prints_the_report(
    cli_members_file, monkeypatch, capsys
):
    run_cli(
        monkeypatch,
        *["--name", "Eve Evans", "--role", "Follower", "--email", "eve@example.com"],
        *["--date-joined", "2026-11-14"],
    )

    assert cli_members_file.read_text(encoding="utf-8") == MEMBERS_TEXT_WITH_EVE
    assert capsys.readouterr().out.startswith(f"Added to {cli_members_file}:\n")


def test_add_member_command_dry_run_and_guest_flags(cli_members_file, monkeypatch, capsys):
    before = cli_members_file.read_bytes()

    run_cli(
        monkeypatch,
        *["--name", "Eve Evans", "--role", "Follower", "--guest", "--dry-run"],
        *["--date-joined", "2026-11-14"],
    )

    assert cli_members_file.read_bytes() == before
    output = capsys.readouterr().out
    assert output.startswith("Dry run, nothing written.")
    assert "  guest  " in output


def test_add_member_command_exits_with_one_when_the_member_is_invalid(
    cli_members_file, monkeypatch, caplog
):
    before = cli_members_file.read_bytes()

    with pytest.raises(SystemExit) as exc_info:
        run_cli(
            monkeypatch,
            *["--name", "Eve Evans", "--role", "Follower", "--date-joined", "2026-11-14"],
        )

    assert exc_info.value.code == 1
    assert "active members must have an email address" in caplog.text
    assert cli_members_file.read_bytes() == before
