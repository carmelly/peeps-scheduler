# Validation Layer Architecture

## Overview

The validation layer provides Pydantic-based validation for all input data files used by Peeps Scheduler. This is **separate from database schema validation** (handled by `db/validate.py`) and focuses exclusively on validating input files before they are processed by the application.

**Design Philosophy**: Collect all validation errors and present them to users in one comprehensive report, rather than failing on the first error. This allows users to fix multiple issues in a single iteration.

---

## Directory Structure

```text
src/peeps_scheduler/validation/
├── __init__.py             # Public API exports and module documentation
├── builders.py             # Schema-to-domain builders
├── errors.py               # Validation error wrappers
├── fields.py               # Reusable field types + validators
├── helpers.py              # Normalization helpers
├── parsers.py              # Event parsing utilities
├── period.py               # Period loading + PeriodData assembly
├── file_schemas/           # File-specific schemas
│   ├── attendance_json.py  # actual_attendance.json schemas
│   ├── members_csv.py      # members.csv schemas
│   ├── period.py           # PeriodFileSchema (aggregate + period_config.json)
│   ├── responses_csv.py    # responses.csv schemas (includes event rows)
│   └── results_json.py     # results.json schemas
└── ARCHITECTURE.md         # This file: design documentation
```

### Module Purposes

**`__init__.py`**

- Module-level documentation
- Usage examples for consumers

**`builders.py`**

- Schema-to-domain builders (Peep/Event/CancelledMemberAvailability/PartnershipRequest)

**`errors.py`**

- File-level error wrappers and aggregation

**`fields.py`**

- Reusable field types and validators shared across schemas

**`parsers.py`**

- Event parsing utilities (event name + datetime parsing)

**`period.py`**

- Period loading orchestration and `PeriodData` assembly

**`file_schemas/members_csv.py`**

- Schemas for `members.csv`

**`file_schemas/responses_csv.py`**

- Schemas for `responses.csv` and optional event header rows

**`file_schemas/attendance_json.py` / `file_schemas/results_json.py`**

- Schemas for `actual_attendance.json` and `results.json`

**`file_schemas/period.py`**

- `PeriodFileSchema` aggregates all file shapes into one validation entry point
- Period config schemas live here (cancelled events, cancelled member availability, partnership requests)
- Cross-file validation helpers live alongside the schema for now

**`helpers.py`**

- Normalization helpers (email normalization)

---

## Error Handling Strategy

Validation errors are surfaced via Pydantic's `ValidationError`. When validating
lists of rows or nested models, Pydantic collects all errors and exposes them
through `e.errors()` as structured error dicts.

### Implementation Approach

```python
from pydantic import ValidationError

try:
    period = PeriodFileSchema.model_validate(payload, context={"ctx": ctx})
except ValidationError as e:
    errors = e.errors()  # list of {"loc": ..., "msg": ..., "type": ...}
```

### Error Message Format

Each Pydantic error dict contains:

- **loc**: Tuple path to the failing field (e.g., `("responses", 3, "Email Address")`)
- **msg**: Human-readable message
- **type**: Error code
- **input**: The invalid value (when available)

### Naming the Failing Files

`load_and_validate_period` validates the whole period as one schema, then names the files behind each error (`period_validation_error` in `validation/period.py`):

- A field error names the file of its top-level field: `members` is `members.csv`, `responses` is `responses.csv`, `results` is `results.json`, `attendance` is `actual_attendance.json`, and the config fields are `period_config.json`.
- A cross-file check names the files it compares. Each check in `validation/file_schemas/period.py` carries them through `in_files(...)`, which raises `CrossFileError` (a `ValueError`). The roster check names only the roster files that exist (`results.json`, `actual_attendance.json`). An error with no known file names the period folder.
- Every failing check is reported, not only the first. The cross-file validator and the file-level validators of `members.csv` and `responses.csv` run each check through an `ErrorCollector` (`validation/errors.py`). A check with several independent problems raises `CheckFailures`, one message each. The collector raises one `ValidationError` with a line per failure, and pydantic reports each line as its own error; a cross-file line carries its files in `ctx["files"]`. A check that needs an earlier one leaves out what that one already reported. Cross-file checks run only when each file passes its own checks.
- The loader raises one exception type, `FileValidationError`. Its `file_path` lists the files, comma-separated, for a cross-file error. Errors in several groups make one `FileValidationError` (`from_groups`) that lists each group in `file_errors`.

---

## Schema Design by File Type

## Event Name Formats

Availability/event strings can appear in two formats:

- **Old format**: date + time range only; duration is not embedded in the string.
  When responses include event rows, those rows supply the duration minutes and
  availability must use this old format.
- **New format**: date + time range + duration embedded in the string. When no
  event rows are present, availability strings may use this format.

Parsing produces an EventSpec with a start datetime and an optional duration
value. Old-format strings yield `duration_minutes=None`; new-format strings
yield a concrete duration. Results/attendance `date` values represent the event
start datetime in `YYYY-MM-DD HH:MM` and are treated as unique identifiers
within a file (timezone derived from validation context).

Event-name fields are context-dependent and require `ValidationContext`
(year + timezone) to parse. Old-format-only fields use `EventNameOldFormatStr`;
availability uses `EventSpecList` to parse into EventSpec entries.

### 1. Responses (responses.csv)

**Purpose**: Validates member response data with availability strings.
Responses can optionally include event header rows (for old-format availability).

**Fields**:

- `Timestamp` (required): Response submission timestamp (MM/DD/YYYY HH:MM:SS)
- `Name` (required): Member name (string, non-empty)
- `Display Name` (optional): Display name (string, non-empty)
- `Email Address` (required): Valid email format
- `Primary Role` (required): "Leader" or "Follower" (case-insensitive)
- `Secondary Role` (optional): Switch preference enum value
- `Max Sessions` (required unless moot): Integer >= 0
- `Availability` (required): List or comma-separated date strings (EventSpecList)
- `Min Interval Days` (required unless moot): Integer >= 0
- Event rows (optional): `Name` (old-format only), `Event Duration` minutes
- `events` (derived): Deduplicated `EventSpec` list extracted from event rows or availability

**Custom Validations**:

- Email format validation (RFC 5322 basic compliance)
- Role enum validation with helpful error messages
- Availability string parsing (EventSpecList):
  - Each date string must parse successfully
  - Weekday must match actual date
  - Time ranges must be valid (end > start)
  - Duration must match CLASS_CONFIG values (when present)
  - Event rows enforce old-format names only (no duration embedded)
- Switch preference must match exact expected strings

**Cross-Field Validations**:

- Availability strings must all use the same format (all old or all new)
- If event rows exist, availability must use the old format and match event rows
- The form leaves out a question only when the period makes it moot, so a missing column takes the moot value and is otherwise an error that names the column:
  - `Max Sessions` missing: 1 when the period has exactly one event.
  - `Min Interval Days` missing: 0 when the period has one event, or every pair of events is 14 or more days apart.
  - An empty cell is not a missing column; it is still an error.

**Error Examples**:

```text
Row 3, Email Address: 'jane.smith.gmail.com' is not a valid email
  → Missing '@' symbol. Format should be 'name@domain.com'

Row 7, Availability: Weekday 'Monday' doesn't match date 'January 15th 2025' (which is a Wednesday)
  → Verify the date is correct

Row 10, Availability: Duration 75 minutes not valid
  → Must be 60, 90, or 120 minutes (configured class durations)
```

### 2. Members (members.csv)

**Purpose**: Validates member roster data

**Fields**:

- `id` (required): Integer > 0, must be unique
- `Name` (required): Full name (non-empty string)
- `Display Name` (required): Display name (non-empty string), unique. A missing or blank value is a validation error. It is the name in `results.json` and `actual_attendance.json`.
- `Email Address` (required): Valid email format, must be unique
- `Role` (required): "Leader" or "Follower"
- `Index` (required): Integer >= 0
- `Priority` (required): Integer >= 0
- `Total Attended` (required): Integer >= 0
- `Active` (required): "TRUE" or "FALSE" (case-insensitive)
- `Date Joined` (required): Date string in MM/DD/YYYY format

**Custom Validations**:

- ID uniqueness check across all rows
- Email uniqueness check (using normalized emails for Gmail)
- Date Joined must be a valid MM/DD/YYYY date string

**Cross-File Validations** (performed in PeriodFileSchema):

- Response emails must exist in members.csv
- Roster entries in results/attendance must reference valid member IDs
- Period config emails must exist in members.csv
- A results or attendance event that no response offered (a hand-made schedule) loads as recorded, with a warning that names the file, event id and date. `results.json` still needs a responses file with events.

**Error Examples**:

```text
Row 15, id: Duplicate ID '42' found
  → IDs must be unique across all members

Row 20, Email Address: Active member missing email address
  → Active members must have a valid email

Row 8, Active: 'Yes' is not valid
  → Must be exactly 'TRUE' or 'FALSE'
```

### 3. Period Config (period_config.json)

**Purpose**: Optional configuration for cancellations, partnership requests, topics and the session type of each event.

**Structure** (single file, optional):

```json
{
  "cancelled_events": ["Friday January 10th - 5pm to 6:30pm"],
  "cancelled_member_availability": [
    {
      "member_email": "member@example.com",
      "events": ["Friday January 17th - 5pm to 6:30pm"]
    }
  ],
  "partnership_requests": [
    {
      "requester_email": "alice@example.com",
      "target_emails": ["bob@example.com"]
    }
  ],
  "session_types": {
    "Friday January 10th - 5pm to 6:30pm": "spotlight",
    "Saturday January 18th - 4pm to 6pm": "deep_dive"
  },
  "events": ["Friday January 10th - 5pm to 6:30pm", "Saturday January 18th - 4pm to 6pm"],
  "future_topics": {
    "options": ["Dips and weight-supported moves", "Paneling vs contra body"],
    "max_votes": 2
  }
}
```

`events` lists the offered events of the period, each with its end time, in the order the form shows them. The form builder reads it before the form goes out. When the key is present, the loader builds the events from it (the index is the event id) and each availability event must be in the list. When it is absent, the events come from the responses: from the `Event:` rows when the file has them, else from the availability answers in date order. `save_period` writes the key for every period and writes `responses.csv` without `Event:` rows.

`session_types` maps an event name, written as in `cancelled_events`, to `spotlight` or `deep_dive`. The loader sets `Event.session_type` from it, and `save_period` writes it back, with the event name in the form the availability form uses. An event with no entry has `session_type` `None`: nothing assumes a type, and there is no period-level default. The form builder reads it (a month with a deep dive has no Partnership Preference question); the scheduler does not yet.

`future_topics` is the vote on future deep-dive topics that the form builder puts on the form: its `options`, with no commas (Sheets joins checkbox answers with commas), and `max_votes`, how many each member may pick. The scheduler does not read it.

**Validations**:

- `cancelled_events` must be a list of event spec strings
- `cancelled_member_availability` entries require `member_email` + `events`
- `partnership_requests` entries require `requester_email` + `target_emails`
- All emails must be valid and exist in `members.csv`
- Cancelled events must exist in extracted response events
- Cancelled availability events must exist in extracted response events
- Cancelled availability events must be in the member's original availability
- Requester email cannot appear in target emails
- Requester emails must be unique across requests
- `session_types` must be a map; each value must be `spotlight` or `deep_dive`
- Each `session_types` event must exist in the offered events, and no event may appear twice
- Each `events` entry must give the end time, and no event may appear twice
- Each availability event of a response must be in `events` when the key is present
- `future_topics.options` must have at least one entry, no commas and no duplicate after normalization; `max_votes` must be between 1 and the option count

**Error Examples**:

```text
cancelled_events[2]: 'Friday February 30th' is invalid
  → February only has 28/29 days

cancelled_member_availability[0].member_email: 'invalid.email' is not valid
  → Must be valid email format

cancelled_member_availability[0].events[1]: event not in member's original availability for alice@example.com
  → Remove the event or update the member's availability

partnership_requests: duplicate requester email in partnerships
  → Each requester can only appear once
```

### 4. Attendance (actual_attendance.json)

**Purpose**: Validates actual event attendance and attendee roster

**Structure**:

```json
{
  "valid_events": [
    {
      "id": 0,
      "date": "2025-05-03 11:00",
      "duration_minutes": 90,
      "attendees": [
        {
          "id": 8,
          "name": "Emma Johnson",
          "role": "Follower"
        }
      ]
    }
  ]
}
```

**Validations**:

- `valid_events` must be a list of event objects
- Each event must have: id, date, duration_minutes, attendees
- Event date must match the format `YYYY-MM-DD HH:MM`
- Each attendee must have: id, name, role
- Attendees list must be non-empty
- No duplicate attendee IDs within attendees
- Event start datetimes and legacy ids are unique within the file
- The roster is not held to the class `max_role`: a recorded roster loads as recorded, and each role above the cap logs a warning with the period, file, event and count. The scheduler keeps the cap for its own assignments.

**Error Examples**:

```text
valid_events[0]: Missing required field 'date'
  → All events must have a valid date in 'YYYY-MM-DD HH:MM' format

valid_events[2].attendees[5]: Invalid role 'lead'
  → Role must be exactly 'Leader' or 'Follower'

valid_events[1].attendees[3].id: Member 42 not found in peeps
  → Attendee ID must reference a valid member from members.csv

valid_events[0].date: 'invalid date string' does not match expected format
  → Date must be in format 'YYYY-MM-DD HH:MM' (e.g., '2025-05-03 11:00')
```

### 5. Results (results.json)

**Purpose**: Validates scheduler output events and reads the run metrics

**Structure**:

```json
{
  "valid_events": [
    {
      "id": 0,
      "date": "2020-01-04 13:00",
      "duration_minutes": 90,
      "attendees": [{ "id": 8, "name": "Emma Johnson", "role": "Follower" }],
      "alternates": [{ "id": 9, "name": "Taylor Smith", "role": "Leader" }]
    }
  ]
}
```

**Validations**:

- `valid_events` must be a list of event objects
- Each event must have: id, date, duration_minutes, attendees, alternates
- Event date must match `YYYY-MM-DD HH:MM` (timezone applied from context)
- Attendees list must be non-empty
- No duplicate attendee IDs within attendees
- No duplicate alternate IDs within alternates
- No overlap between attendee and alternate IDs
- Event start datetimes and legacy ids are unique within the file
- As for attendance, the roster is not held to the class `max_role`; a role above the cap loads with a warning
- The run metrics are optional numbers: `num_unique_attendees`, `priority_fulfilled`, `partnerships_fulfilled`, `mutual_unique_fulfilled`, `mutual_repeat_fulfilled`, `one_sided_fulfilled`, `system_weight` and `normalized_utilization`. `PeriodData.results_metrics` holds the ones the file has, and is `None` for a hand-made schedule that has none. `save_period` writes them back. A metric that is not a number is an error. Other keys (`leaders_string`, `unscheduled_peeps`, `topic_assignments`) are ignored.

---

## Integration with file_io.py

Validation is performed after parsing file contents into in-memory structures.
`file_io` remains responsible for reading CSV/JSON and shaping raw data; schemas
validate the resulting payload.

The CLI does not call this layer directly. It loads a period through
`period_io.FilePeriodLoader`, which takes the year from the period name and calls
`load_and_validate_period` (see `docs/architecture/baseline-v1-overview.md`,
section 3.4a).

### Integration Pattern

```python
def load_period(paths, ctx):
    payload = {
        "members": load_members_csv(paths.members),
        "responses": load_responses_csv(paths.responses),
        "results": load_results_json(paths.results),
        "attendance": load_attendance_json(paths.attendance),
    }
    if paths.period_config:
        with open(paths.period_config) as f:
            period_config = json.load(f)
        payload["cancelled_events"] = period_config.get("cancelled_events", [])
        payload["cancelled_member_availability"] = period_config.get(
            "cancelled_member_availability", []
        )
        payload["partnership_requests"] = period_config.get("partnership_requests", [])
        payload["session_types"] = period_config.get("session_types", {})

    return PeriodFileSchema.model_validate(payload, context={"ctx": ctx})
```

---

## Key Validation Concerns Addressed

This design addresses issues identified in the task guidance:

1. **Email format validation** (#005, #031)
   - Implemented in ResponsesCsvFileSchema and MembersCsvFileSchema
   - Uses email-validator library for RFC compliance
   - Provides clear error messages for common mistakes

2. **Date format and weekday-date matching** (#030, #034)
   - Custom validator in availability string parsing
   - Checks weekday name matches actual date
   - Validates month day counts (no Feb 30th, etc.)

3. **Duplicate event detection** (#032)
   - Enforced in list-level schemas (event rows, results, attendance)
   - Detects duplicate start datetimes and legacy ids

4. **Event datetime format consistency** (#036)
   - Validates time range format in availability strings
   - Ensures duration matches CLASS_CONFIG
   - Consistent parsing between responses and period_config cancellations

5. **Unknown email references** (#037)
   - Cross-file validation between responses, members, and period_config entries
   - Normalized email comparison (Gmail dot-ignoring)

6. **Cancelled availability consistency**
   - Cancelled events must exist in extracted response events
   - Cancelled availability events must be in the member's original availability

---

## Testing Strategy

Tests are written **first** (TDD workflow):

### CSV Schema Tests

- Valid data passes validation
- Invalid emails rejected with helpful messages
- Invalid roles rejected with enum guidance
- Availability string parsing edge cases
- Duplicate detection (IDs, emails)

### JSON Schema Tests

- Valid JSON structures pass
- Missing required fields rejected
- Invalid event formats rejected
- Cancelled availability must be in member availability
- Duplicate requester emails rejected
- Self-partnership rejection

### Integration Tests

- End-to-end PeriodFileSchema validation
- Cross-file validation (responses + members, roster entries, period_config)
- Error collection (multiple errors in one file)

---

## Future Enhancements

Potential improvements:

1. **Configurable Validation**: Allow users to disable specific validations
2. **Auto-Fix Suggestions**: Provide suggested corrections for common errors
3. **Batch Validation**: Validate multiple files at once with combined report
4. **Web UI Integration**: Display validation errors in web interface (future phases)
5. **Schema Versioning**: Support multiple schema versions for backward compatibility
