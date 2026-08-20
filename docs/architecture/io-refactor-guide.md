# IO Refactor Guide

This guide outlines the refactor to isolate file validation, split domain models, and introduce loader/saver adapters without changing file formats.

## Goals

- Scheduler depends only on domain objects.
- File validation is isolated under adapters/file.
- Loader and saver are passed independently.
- Domain models are split for clarity and future DB support.

## Step-by-step plan

### 1) Introduce adapter interfaces

- Define protocols:
  - PeriodLoader: load_period(period_id) -> PeriodData
  - PeriodSaver: save_results(period_id, EventSequence) and save_members_updated(period_id, peeps)
- Decide where the protocols live (e.g., adapters/base.py).

### 2) Move validation into adapters/file/validation and rename builders to mappers

- Create adapters/file/validation/ package.
- Move current validation modules under it (file_schemas, parsers, helpers, period).
- Rename builders to mappers and move them to adapters/file/mappers.py.
- Update imports to new paths in one pass (no compatibility re-exports).
- Keep public API for file validation localized to file adapter.

### 3) Implement FilePeriodLoader

- Read raw files (CSV/JSON) and normalize text if needed.
- Validate using adapters/file/validation.
- Build domain PeriodData with mappers.

### 4) Implement FilePeriodSaver

- Save results.json from EventSequence
- Save members_updated.csv from updated peeps
- Keep serialization logic outside of domain objects
- Remove file_io usage once saver exists

### 5) Refactor scheduler to accept loader and saver

- Update Scheduler constructor to accept loader and saver separately.
- Scheduler.run should request PeriodData via loader and save via saver.
- Apply-results should use loader and saver as well.
- Remove DataManager usage from Scheduler and CLI paths

### 6) Split domain models and move PeriodData into models

- Create models/peep.py, models/event.py, models/event_sequence.py, models/partnership.py
- Introduce:
  - PeepIdentity
  - PeepStats
  - PeepPeriodPreferences
  - PeepScheduleState
  - PeriodPeep
  - EventDefinition
  - EventRoster
  - ScheduledEvent
- Move PeriodData into models and update mappers and scheduler to use new types.

### 7) Update tests

- Split scheduler tests by topic to reduce size.
- Update fixtures to build PeriodPeep and ScheduledEvent.
- Adjust golden master expectations if output schema changes.

## Risks and mitigations

- Risk: output schema changes break golden master
  - Mitigation: update fixtures and keep a migration note in tests

- Risk: new model split breaks scheduler logic
  - Mitigation: keep a wrapper with compatibility properties (PeriodPeep, ScheduledEvent)

- Risk: import churn after moving validation
  - Mitigation: update all import paths in one commit

## Suggested commit order

1. Add protocols and file adapters (no behavior changes)
2. Move validation under adapters/file/validation and rename builders to mappers
3. Implement FilePeriodLoader/FilePeriodSaver and remove file_io usage
4. Update scheduler to use loader/saver and remove DataManager usage
5. Split domain models, move PeriodData, update mappers/scheduler
6. Update tests and fixtures

## Test strategy

- Run validation tests after moving validation
- Run scheduler tests after loader/saver changes
- Run full suite after model split
