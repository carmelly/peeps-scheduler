# IO Architecture

## Purpose

Defines a clean IO boundary so the scheduler works only with domain objects, while file-specific validation and parsing live in file adapters. This prepares the codebase for a future DB or webapp without changing scheduler logic.

## Scope

- File input validation is an adapter concern.
- Scheduler consumes domain objects only.
- CLI stays outside the scheduler and orchestrates loaders/savers.

Non-goals:

- Changing file formats.
- Implementing DB adapters now.

## High-level structure

Package layout:

```text
src/peeps_scheduler/
  adapters/
    file/
      loader.py
      saver.py
      mappers.py
      validation/
        file_schemas/
        parsers.py
        helpers.py
        period.py
    db/
      loader.py
      saver.py
  models/
    peep.py
    event.py
    event_sequence.py
    partnership.py
  scheduler.py
  main.py
```

## Core responsibilities

### Domain models (pure scheduling)

- Own scheduling logic and mutable state.
- Do not parse files or validate file formats.
- Do not depend on Pydantic or schema types.

Domain split:

- PeepIdentity: stable member info (id, name, email, active, date_joined)
- PeepStats: persistent stats (priority, total_attended)
- PeepPeriodPreferences: period role and response-based preferences
- PeepScheduleState: per-run scheduling state (num_events, assigned_event_dates)
- PeriodPeep: wrapper that exposes convenience properties for scheduling

- EventDefinition: id, date, duration_minutes, topic
- EventRoster: attendees, alternates, assignment order, balance logic
- ScheduledEvent: definition + roster

### Validation (file-only)

- Lives under adapters/file/validation
- Validates CSV/JSON structure and cross-file references
- Provides parsers and schemas; file mappers produce domain objects from validated data

### IO adapters

- File loader: uses file validation + mappers to create PeriodData
- File saver: writes results.json and members_updated.csv
- DB adapters (future): load/save PeriodData without file validation

### Scheduler

- Accepts explicit loader and saver objects
- Operates only on PeriodData and domain objects
- Does not import Pydantic, file schemas, or file IO

### CLI (main.py)

- Parses arguments
- Instantiates file loader/saver
- Calls scheduler methods

## Data flow

File scheduler run:

1. CLI passes period path to FilePeriodLoader
2. FilePeriodLoader reads files, validates schemas
3. Mappers produce PeriodData with PeriodPeep and ScheduledEvent
4. Scheduler runs assignment and saves results through saver

Apply results:

1. CLI passes period path to FilePeriodLoader
2. Loader validates members + attendance files
3. Scheduler applies attendance and sends roster to saver

## Extension points

- Add DbPeriodLoader/DbPeriodSaver without touching scheduler
- Add new validation rules in adapters/file/validation only
- Swap CLI to use a different loader/saver based on flags

## Error handling

- File loader raises FileValidationError for schema issues
- Scheduler raises RuntimeError for internal invariant violations
- CLI catches and reports validation errors

## Naming conventions

- Loader/saver classes end with Loader or Saver
- Validation modules include file in the package path to signal scope
- PeriodPeep and ScheduledEvent are the primary domain types
