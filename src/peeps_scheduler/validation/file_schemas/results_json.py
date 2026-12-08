from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from peeps_scheduler.validation.file_schemas.attendance_json import (
    BaseEventJsonSchema,
    RosterEntryJsonSchema,
)
from peeps_scheduler.validation.helpers import validate_unique


class ResultEventJsonSchema(BaseEventJsonSchema):
    alternates: list[RosterEntryJsonSchema] = Field(alias="alternates")

    @field_validator("alternates", mode="after")
    @classmethod
    def set_alternate_index_order(cls, v: list[RosterEntryJsonSchema]):
        alternate_ids = [entry.id for entry in v]
        validate_unique(alternate_ids, msg="duplicate alternate id")
        for idx, entry in enumerate(v):
            entry.index_order = idx
        return v

    @model_validator(mode="after")
    def validate_no_overlap(self):
        attendee_ids = {entry.id for entry in self.attendees}
        alternate_ids = {entry.id for entry in self.alternates}
        if attendee_ids & alternate_ids:
            raise ValueError("attendees and alternates overlap")
        return self


METRIC_NAMES = (
    "num_unique_attendees",
    "priority_fulfilled",
    "partnerships_fulfilled",
    "mutual_unique_fulfilled",
    "mutual_repeat_fulfilled",
    "one_sided_fulfilled",
    "system_weight",
    "normalized_utilization",
)


class ResultsJsonSchema(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True, extra="ignore")

    valid_events: list[ResultEventJsonSchema] = Field(alias="valid_events")

    # The run metrics. A hand-made schedule has none, and an old file has some.
    num_unique_attendees: int | None = None
    priority_fulfilled: int | None = None
    partnerships_fulfilled: int | None = None
    mutual_unique_fulfilled: int | None = None
    mutual_repeat_fulfilled: int | None = None
    one_sided_fulfilled: int | None = None
    system_weight: int | float | None = None
    normalized_utilization: int | float | None = None

    def metrics(self) -> dict | None:
        """The run metrics that the file holds, or None when it holds none."""
        found = {
            name: getattr(self, name) for name in METRIC_NAMES if getattr(self, name) is not None
        }
        return found or None

    @model_validator(mode="after")
    def validate_unique_events(self):
        starts = [event.start_dt for event in self.valid_events]
        validate_unique(starts, msg="duplicate event start")
        legacy_ids = [event.legacy_id for event in self.valid_events]
        validate_unique(legacy_ids, msg="duplicate legacy id")
        return self
