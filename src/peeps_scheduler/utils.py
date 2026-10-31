import datetime
import itertools
import json
import logging
from decimal import ROUND_HALF_UP, Decimal
from peeps_scheduler.constants import CLASS_CONFIG, DATE_FORMAT, DATESTR_FORMAT
from peeps_scheduler.data_manager import get_data_manager


def generate_event_permutations(events):
    """Generates all possible permutations of event sequences as a list of event ids."""

    if not events:
        return []
    event_ids = [event.id for event in events]
    index_sequences = list(itertools.permutations(event_ids, len(event_ids)))

    logging.debug(f"Total permutations: {len(index_sequences)}")
    return index_sequences


def setup_logging(verbose=False):
    stream_log_level = logging.DEBUG if verbose else logging.INFO

    # stream level is set by the verbose arg
    stream_handler = logging.StreamHandler()
    stream_handler.setLevel(stream_log_level)

    # file level is alway DEBUG
    file_handler = logging.FileHandler("debug.log")
    file_handler.setLevel(logging.DEBUG)

    logging.basicConfig(
        level=logging.DEBUG,
        format="%(asctime)s - %(levelname)s - %(message)s",
        handlers=[stream_handler, file_handler],
    )


def format_event_date_str(date_str):
    dt = datetime.datetime.strptime(date_str, DATE_FORMAT)
    formatted = dt.strftime(DATESTR_FORMAT)
    formatted = formatted.replace(" 0", " ")
    formatted = formatted[:-2] + formatted[-2:].lower()
    return formatted


def _event_sort_key(event):
    date_str = event.get("date", "")
    try:
        return (0, datetime.datetime.strptime(date_str, DATE_FORMAT))
    except (TypeError, ValueError):
        return (1, date_str or "")


def _by_role(people, role):
    return [person for person in people if person.get("role") == role]


def _price_per_person(duration, attendee_count):
    if not attendee_count:
        return 0
    price = Decimal(str(CLASS_CONFIG[duration]["price"])) / attendee_count
    return int(price.quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def _role_line(label, attendees, alternates):
    line = f"- **{label} ({len(attendees)}):** " + ", ".join(
        sorted(person["name"] for person in attendees)
    )
    if alternates:
        line += " [alt: " + ", ".join(person["name"] for person in alternates) + "]"
    return line


EN_DASH = "\N{EN DASH}"


def _count_phrase(count, role, noun):
    return f"{count} {role} {noun if count == 1 else noun + 's'}"


ROLES = ("leader", "follower")
OTHER_ROLE = {"leader": "follower", "follower": "leader"}


def _let_in_phrase(let_in, open_spots, role=None):
    """Say how many of the shortage role's open spots let an alternate in.

    `role` names the shortage role when both roles have open spots.
    """
    noun = f" {role}" if role else ""
    if let_in == open_spots == 1:
        return f"the{noun} lets 1 alt in" if role else "it lets 1 alt in"
    if let_in == open_spots:
        return f"each{noun} lets 1 alt in"
    if let_in == 1:
        return f"the first{noun} lets 1 alt in"
    plural = f"{noun}s" if role else ""
    return f"the first {let_in}{plural} let {let_in} alts in"


def _upcoming_status_line(event):
    max_role = CLASS_CONFIG[event["duration_minutes"]]["max_role"]
    attendees = {role: len(_by_role(event.get("attendees", []), role)) for role in ROLES}
    alternates = {role: len(_by_role(event.get("alternates", []), role)) for role in ROLES}
    open_spots = {role: max(0, max_role - attendees[role] - alternates[role]) for role in ROLES}

    parts = [_count_phrase(open_spots[role], role, "spot") for role in ROLES if open_spots[role]]
    if not parts:
        return "- **Status:** ✅ Fully booked"
    status = f"- **Status:** 🟡 {' and '.join(parts)} open"

    for alt_role in ROLES:
        short_role = OTHER_ROLE[alt_role]
        let_in = min(
            alternates[alt_role],
            max(0, max_role - attendees[alt_role]),
            open_spots[short_role],
        )
        if let_in:
            named_role = short_role if len(parts) == 2 else None
            phrase = _let_in_phrase(let_in, open_spots[short_role], named_role)
            return f"{status} {EN_DASH} {phrase}"
    return status


def _session_lines(event, show_alternates=True, fallback_topic=None):
    duration = event.get("duration_minutes")
    attendees = event.get("attendees", [])
    alternates = event.get("alternates", []) if show_alternates else []
    price = _price_per_person(duration, len(attendees))
    lines = [f"## 📆 {format_event_date_str(event['date'])}, {duration} mins, ${price}/person"]
    topic = event.get("topic") or fallback_topic
    if topic:
        lines.append(f"## Deep-Dive Topic: {topic}")
    lines.append(
        _role_line("Leaders", _by_role(attendees, "leader"), _by_role(alternates, "leader"))
    )
    lines.append(
        _role_line("Followers", _by_role(attendees, "follower"), _by_role(alternates, "follower"))
    )
    return lines


def format_results_markdown(results: dict, attendance: dict | None = None) -> str:
    """Render scheduled sessions as markdown for the Notion schedule page."""
    blocks = []

    if attendance is None:
        for event in sorted(results.get("valid_events", []), key=_event_sort_key):
            lines = _session_lines(event)
            lines.append(_upcoming_status_line(event))
            blocks.append("\n".join(lines))
    else:
        attended_by_date = {e["date"]: e for e in attendance.get("valid_events", [])}
        for event in sorted(results.get("valid_events", []), key=_event_sort_key):
            attended = attended_by_date.get(event["date"])
            if attended:
                lines = _session_lines(
                    attended, show_alternates=False, fallback_topic=event.get("topic")
                )
            else:
                lines = _session_lines(event, show_alternates=False)
                lines.append("- **Status: ❌** Cancelled")
            blocks.append("\n".join(lines))

    return "\n\n".join(blocks) + "\n"


def print_results_summary(
    period_slug, results_filename="results.json", markdown=False, attendance=False
):
    dm = get_data_manager()
    period_path = dm.get_period_path(period_slug)
    results_path = period_path / results_filename

    if not results_path.exists():
        raise FileNotFoundError(f"Results file not found: {results_path}")

    with results_path.open(encoding="utf-8") as f:
        results = json.load(f)

    if markdown:
        attendance_data = None
        if attendance:
            attendance_path = period_path / "actual_attendance.json"
            if not attendance_path.exists():
                raise FileNotFoundError(f"Attendance file not found: {attendance_path}")
            with attendance_path.open(encoding="utf-8") as f:
                attendance_data = json.load(f)
        print(format_results_markdown(results, attendance_data), end="")
    else:
        events = results.get("valid_events", [])

        for event in sorted(events, key=_event_sort_key):
            date_str = event.get("date", "")
            duration = event.get("duration_minutes")
            topic = event.get("topic")
            leaders = event.get("leaders_string", "")
            followers = event.get("followers_string", "")
            if not leaders and not followers:
                attendees = event.get("attendees", []) or []
                leader_names = []
                follower_names = []
                for attendee in attendees:
                    name = attendee.get("name") or attendee.get("id")
                    if not name:
                        continue
                    role = str(attendee.get("role", "")).lower()
                    if role == "leader":
                        leader_names.append(str(name))
                    elif role == "follower":
                        follower_names.append(str(name))

                if leader_names:
                    leaders = f"Leaders({len(leader_names)}): {', '.join(sorted(leader_names))}"
                if follower_names:
                    followers = (
                        f"Followers({len(follower_names)}): {', '.join(sorted(follower_names))}"
                    )
            topic_scores = event.get("topic_scores", [])

            try:
                date_label = format_event_date_str(date_str)
            except (TypeError, ValueError):
                date_label = date_str or "Unknown date"

            header = date_label
            if duration:
                header += f", {duration} mins"
            if topic:
                header += f" -> {topic}"
            print(header)

            if leaders:
                print(f"  {leaders}")
            if followers:
                print(f"  {followers}")

            if topic_scores:
                print("  Topic scores:")
                for item in topic_scores:
                    topic_name = item.get("topic", "")
                    score = item.get("score", 0)
                    print(f"    - {topic_name}: {score}")

            print()
