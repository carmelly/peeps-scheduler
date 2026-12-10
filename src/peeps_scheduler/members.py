import csv
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from peeps_scheduler.file_io import PEEPS_CSV_FIELDS
from peeps_scheduler.validation.file_schemas.members_csv import MembersCsvFileSchema


@dataclass
class AddMemberResult:
    rows: list[dict]
    new_row: dict
    renamed: list[tuple[str, str, str]]


def _first_word(text: str) -> str:
    words = text.split()
    return words[0] if words else ""


def _with_last_initial(first_name: str, full_name: str) -> str:
    return f"{first_name} {full_name.split()[-1][0].upper()}."


def _format_date_joined(rows: list[dict], joined: date) -> str:
    if rows and "/" in rows[0]["Date Joined"]:
        return f"{joined.month}/{joined.day}/{joined.year}"
    return joined.isoformat()


def _plan_display_names(rows: list[dict], name: str) -> tuple[str, dict[str, str]]:
    """Return the new member's display name and the new display name by id of renamed rows."""
    first_name = _first_word(name)
    if not any(_first_word(row["Display Name"]).lower() == first_name.lower() for row in rows):
        return first_name, {}

    new_display_name = _with_last_initial(first_name, name)
    renames = {
        row["id"]: _with_last_initial(first_name, row["Name"])
        for row in rows
        if row["Display Name"].lower() == first_name.lower()
    }
    final_display_names = {renames.get(row["id"], row["Display Name"]).lower() for row in rows}
    if new_display_name.lower() in final_display_names:
        raise ValueError(
            f"display name '{new_display_name}' is taken; pass an explicit display name"
        )
    return new_display_name, renames


def add_member_to_rows(
    rows: list[dict],
    *,
    name: str,
    role: str,
    email: str | None,
    display_name: str | None,
    date_joined: date,
    guest: bool,
) -> AddMemberResult:
    if display_name is None:
        display_name, renames = _plan_display_names(rows, name)
    else:
        renames = {}

    new_row = {
        "id": str(max((int(row["id"]) for row in rows), default=0) + 1),
        "Name": name,
        "Display Name": display_name,
        "Email Address": email or "",
        "Role": role.lower(),
        "Index": "0",
        "Priority": "0",
        "Total Attended": "0",
        "Active": "FALSE" if guest else "TRUE",
        "Date Joined": _format_date_joined(rows, date_joined),
    }

    insertion_index = max(
        (position + 1 for position, row in enumerate(rows) if int(row["Priority"]) > 0),
        default=0,
    )
    result_rows = [row.copy() for row in rows]
    for row in result_rows:
        if row["id"] in renames:
            row["Display Name"] = renames[row["id"]]
    result_rows.insert(insertion_index, new_row)
    for position, row in enumerate(result_rows):
        row["Index"] = str(position)

    MembersCsvFileSchema.model_validate(result_rows)

    renamed = [
        (row["id"], row["Display Name"], renames[row["id"]]) for row in rows if row["id"] in renames
    ]
    return AddMemberResult(rows=result_rows, new_row=new_row, renamed=renamed)


def _build_report(
    members_path: Path, result: AddMemberResult, *, guest: bool, dry_run: bool
) -> str:
    new_row = result.new_row
    new_index = int(new_row["Index"])
    guest_marker = "  guest" if guest else ""
    heading = (
        f"Dry run, nothing written. Would add to {members_path}:"
        if dry_run
        else f"Added to {members_path}:"
    )
    member_line = (
        f"  id {new_row['id']}  index {new_index}  {new_row['Name']}  {new_row['Role']}"
        f'{guest_marker}  display "{new_row["Display Name"]}"'
    )
    lines = [heading, member_line]
    if result.renamed:
        lines.append("Display names changed:")
        lines.extend(
            f'  id {member_id}  "{old}" -> "{new}"' for member_id, old, new in result.renamed
        )
    shifted = len(result.rows) - 1 - new_index
    if shifted > 0:
        lines.append(f"Renumbered: {shifted} existing row(s) shifted down")
    return "\n".join(lines)


def add_member_to_file(
    members_path: Path,
    *,
    name: str,
    role: str,
    email: str | None,
    display_name: str | None,
    date_joined: date,
    guest: bool,
    dry_run: bool,
) -> str:
    members_path = Path(members_path)
    line_terminator = "\r\n" if b"\r\n" in members_path.read_bytes() else "\n"

    with members_path.open(newline="", encoding="utf-8") as csvfile:
        reader = csv.DictReader(csvfile)
        if reader.fieldnames != PEEPS_CSV_FIELDS:
            raise ValueError(
                f"members.csv header mismatch: expected {PEEPS_CSV_FIELDS}, got {reader.fieldnames}"
            )
        rows = list(reader)

    result = add_member_to_rows(
        rows,
        name=name,
        role=role,
        email=email,
        display_name=display_name,
        date_joined=date_joined,
        guest=guest,
    )

    if not dry_run:
        with members_path.open("w", newline="", encoding="utf-8") as csvfile:
            writer = csv.DictWriter(
                csvfile, fieldnames=PEEPS_CSV_FIELDS, lineterminator=line_terminator
            )
            writer.writeheader()
            writer.writerows(result.rows)

    return _build_report(members_path, result, guest=guest, dry_run=dry_run)
