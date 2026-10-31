# ruff: noqa: RUF001  # the Notion status key uses an en dash

import json
import sys
from unittest.mock import Mock
import pytest
from peeps_scheduler import constants, utils
from peeps_scheduler.main import main
from peeps_scheduler.utils import format_results_markdown


@pytest.fixture(autouse=True)
def class_config(monkeypatch):
    """Pin class sizes so tests do not depend on hand edits to constants."""
    monkeypatch.setitem(
        constants.CLASS_CONFIG,
        90,
        {"price": 195.0, "min_role": 4, "max_role": 7, "allow_downgrade": True},
    )
    monkeypatch.setitem(
        constants.CLASS_CONFIG,
        120,
        {"price": 260.0, "min_role": 6, "max_role": 9, "allow_downgrade": True},
    )


def _people(names, role, start_id):
    return [{"id": start_id + i, "name": name, "role": role} for i, name in enumerate(names)]


def _event(
    date,
    duration,
    leaders,
    followers,
    alt_leaders=(),
    alt_followers=(),
    topic=None,
    event_id=0,
):
    event = {
        "id": event_id,
        "date": date,
        "duration_minutes": duration,
        "attendees": _people(leaders, "leader", 100) + _people(followers, "follower", 200),
        "alternates": _people(alt_leaders, "leader", 300) + _people(alt_followers, "follower", 400),
    }
    if topic is not None:
        event["topic"] = topic
    return event


def _names(prefix, count):
    return [f"{prefix}{i}" for i in range(1, count + 1)]


def _status_line(markdown):
    return next(line for line in markdown.splitlines() if line.startswith("- **Status"))


def test_upcoming_session_renders_full_block():
    """Happy path: heading, topic, sorted roles with alternates, and status."""
    results = {
        "valid_events": [
            _event(
                "2026-11-14 12:00",
                90,
                leaders=["Lena", "Abe", "Kim", "Dov", "Bo"],
                followers=["Zed", "Cy", "Eve", "Al", "Mo"],
                alt_followers=["Yara", "Gus", "Ida"],
                topic="One-footed spins",
            )
        ]
    }

    markdown = format_results_markdown(results)

    assert markdown == (
        "## 📆 Saturday November 14 - 12pm, 90 mins, $20/person\n"
        "## Deep-Dive Topic: One-footed spins\n"
        "- **Leaders (5):** Abe, Bo, Dov, Kim, Lena\n"
        "- **Followers (5):** Al, Cy, Eve, Mo, Zed [alt: Yara, Gus, Ida]\n"
        "- **Status:** 🟡 2 leader spots open – each lets 1 alt in\n"
    )


def test_session_without_topic_has_no_topic_line():
    """Edge case: a regular session prints no Deep-Dive Topic heading."""
    results = {"valid_events": [_event("2026-11-21 12:00", 120, _names("L", 7), _names("F", 7))]}

    markdown = format_results_markdown(results)

    lines = markdown.splitlines()
    assert lines[0] == "## 📆 Saturday November 21 - 12pm, 120 mins, $19/person"
    assert lines[1] == "- **Leaders (7):** L1, L2, L3, L4, L5, L6, L7"
    assert "Deep-Dive Topic" not in markdown


def test_price_rounds_half_up():
    """Edge case: $260 / 8 = $32.50 rounds to $33, not banker's $32."""
    results = {"valid_events": [_event("2026-11-21 12:00", 120, _names("L", 4), _names("F", 4))]}

    markdown = format_results_markdown(results)

    assert markdown.splitlines()[0] == "## 📆 Saturday November 21 - 12pm, 120 mins, $33/person"


@pytest.mark.parametrize(
    "leaders,followers,alt_leaders,alt_followers,expected",
    [
        (7, 7, 0, 0, "- **Status:** ✅ Fully booked"),
        (6, 6, 0, 1, "- **Status:** 🟡 1 leader spot open – it lets 1 alt in"),
        (6, 6, 0, 3, "- **Status:** 🟡 1 leader spot open – it lets 1 alt in"),
        (5, 6, 0, 2, "- **Status:** 🟡 2 leader spots open – the first lets 1 alt in"),
        (5, 7, 0, 1, "- **Status:** 🟡 2 leader spots open"),
        (
            4,
            4,
            0,
            2,
            (
                "- **Status:** 🟡 3 leader spots and 1 follower spot open"
                " – the first 2 leaders let 2 alts in"
            ),
        ),
        (5, 7, 0, 0, "- **Status:** 🟡 2 leader spots open"),
        (6, 5, 0, 0, "- **Status:** 🟡 1 leader spot and 2 follower spots open"),
        (5, 5, 0, 0, "- **Status:** 🟡 2 leader spots and 2 follower spots open"),
        (6, 6, 1, 1, "- **Status:** ✅ Fully booked"),
    ],
    ids=[
        "at-capacity",
        "follower-alt-fills-follower-spot",
        "only-alts-with-room-are-let-in",
        "first-spot-lets-alt-in",
        "alts-blocked-when-role-full",
        "fewer-alts-than-shortage",
        "unbalanced",
        "both-roles-mixed-plural",
        "both-roles-plural",
        "alts-in-both-roles",
    ],
)
def test_upcoming_status_counts_spots_net_of_alternates(
    leaders, followers, alt_leaders, alt_followers, expected
):
    """Spots per role are max_role minus attendees minus that role's alternates.

    The suffix says how many of the shortage role's open spots let an alternate
    in: alternates only get in while their own role is below max_role.
    """
    results = {
        "valid_events": [
            _event(
                "2026-11-14 12:00",
                90,
                _names("L", leaders),
                _names("F", followers),
                alt_leaders=_names("AL", alt_leaders),
                alt_followers=_names("AF", alt_followers),
            )
        ]
    }

    markdown = format_results_markdown(results)

    assert _status_line(markdown) == expected


def test_sessions_print_oldest_first_separated_by_blank_line():
    """Sessions sort by date and each block is separated by one blank line."""
    later = _event("2026-11-21 12:00", 120, _names("L", 9), _names("F", 9), event_id=1)
    earlier = _event("2026-11-14 12:00", 90, _names("L", 7), _names("F", 7), event_id=0)

    markdown = format_results_markdown({"valid_events": [later, earlier]})

    blocks = markdown.rstrip("\n").split("\n\n")
    assert [block.splitlines()[0] for block in blocks] == [
        "## 📆 Saturday November 14 - 12pm, 90 mins, $14/person",
        "## 📆 Saturday November 21 - 12pm, 120 mins, $14/person",
    ]


def test_attended_session_uses_attendance_without_status():
    """Past format: names and price come from attendance; no status line, no alternates."""
    scheduled = _event(
        "2026-10-24 12:00",
        90,
        _names("L", 5),
        _names("F", 5),
        alt_followers=["Yara"],
        topic="Rides",
    )
    attended = _event(
        "2026-10-24 12:00", 90, ["Kim", "Abe", "Dov", "Bo"], ["Zed", "Al", "Cy", "Mo"]
    )

    markdown = format_results_markdown(
        {"valid_events": [scheduled]}, attendance={"valid_events": [attended]}
    )

    assert markdown == (
        "## 📆 Saturday October 24 - 12pm, 90 mins, $24/person\n"
        "## Deep-Dive Topic: Rides\n"
        "- **Leaders (4):** Abe, Bo, Dov, Kim\n"
        "- **Followers (4):** Al, Cy, Mo, Zed\n"
    )


def test_scheduled_session_missing_from_attendance_is_cancelled():
    """Past format: a scheduled session with no attendance record prints as cancelled."""
    attended = _event("2026-09-12 12:00", 120, _names("A", 9), _names("B", 9), event_id=0)
    cancelled = _event(
        "2026-09-26 12:00",
        120,
        ["Kim", "Abe", "Dov", "Bo"],
        ["Zed", "Al", "Cy", "Mo"],
        alt_leaders=["Gus"],
        event_id=1,
    )

    markdown = format_results_markdown(
        {"valid_events": [cancelled, attended]},
        attendance={"valid_events": [{**attended, "id": 7}]},
    )

    blocks = markdown.rstrip("\n").split("\n\n")
    assert len(blocks) == 2
    assert "Status" not in blocks[0]
    assert blocks[1] == (
        "## 📆 Saturday September 26 - 12pm, 120 mins, $33/person\n"
        "- **Leaders (4):** Abe, Bo, Dov, Kim\n"
        "- **Followers (4):** Al, Cy, Mo, Zed\n"
        "- **Status: ❌** Cancelled"
    )


@pytest.fixture
def period_folder(tmp_path, monkeypatch):
    """A period folder with one attended and one cancelled session."""
    attended = _event("2026-09-12 12:00", 120, _names("A", 9), _names("B", 9), event_id=0)
    cancelled = _event("2026-09-26 12:00", 120, _names("L", 4), _names("F", 4), event_id=1)
    (tmp_path / "results.json").write_text(
        json.dumps({"valid_events": [attended, cancelled]}), encoding="utf-8"
    )
    (tmp_path / "actual_attendance.json").write_text(
        json.dumps({"valid_events": [attended]}), encoding="utf-8"
    )
    data_manager = Mock()
    data_manager.get_period_path.return_value = tmp_path
    monkeypatch.setattr(utils, "get_data_manager", lambda: data_manager)
    return tmp_path


@pytest.mark.parametrize(
    "flags,expected_status_lines",
    [
        (
            ["--markdown"],
            [
                "- **Status:** ✅ Fully booked",
                "- **Status:** 🟡 5 leader spots and 5 follower spots open",
            ],
        ),
        (["--markdown", "--attendance"], ["- **Status: ❌** Cancelled"]),
    ],
    ids=["results-upcoming-format", "attendance-past-format"],
)
def test_pretty_results_markdown_flags_choose_source(
    period_folder, monkeypatch, capsys, flags, expected_status_lines
):
    """--markdown prints from results.json; adding --attendance prints the past format."""
    monkeypatch.setattr(
        sys, "argv", ["peeps", "pretty-results", "--period-folder", "2026-09", *flags]
    )

    main()

    output = capsys.readouterr().out
    status_lines = [line for line in output.splitlines() if line.startswith("- **Status")]
    assert status_lines == expected_status_lines
    assert output.startswith("## 📆 Saturday September 12 - 12pm, 120 mins, $14/person\n")


def test_pretty_results_attendance_requires_markdown(period_folder, monkeypatch, capsys):
    """Error case: --attendance without --markdown is rejected by the parser."""
    monkeypatch.setattr(
        sys, "argv", ["peeps", "pretty-results", "--period-folder", "2026-09", "--attendance"]
    )

    with pytest.raises(SystemExit) as exc_info:
        main()

    assert exc_info.value.code == 2
    assert "--attendance requires --markdown" in capsys.readouterr().err
