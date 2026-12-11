"""Comparable form of a PeriodData, for checking that two stores hold the same period."""

import dataclasses
from peeps_scheduler.models import Event, Peep
from peeps_scheduler.validation.period import PeriodData


def _reference(value):
    """Replace a nested peep or event with its id, so that the snapshot stays finite."""
    if isinstance(value, Peep):
        return ("peep", value.id)
    if isinstance(value, Event):
        return ("event", value.id)
    if isinstance(value, list | tuple):
        return [_reference(item) for item in value]
    return value


def _item(value):
    if isinstance(value, Peep | Event) or dataclasses.is_dataclass(value):
        return {name: _reference(field) for name, field in vars(value).items()}
    return value


def period_snapshot(data: PeriodData) -> dict:
    """Return plain data that is equal for two PeriodData with the same content.

    Every attribute of each peep, event and record takes part, so a new domain field
    is compared without a change here.
    """
    return {
        field.name: _field_value(getattr(data, field.name)) for field in dataclasses.fields(data)
    }


def _field_value(value):
    if value is None or isinstance(value, dict):
        return value
    if dataclasses.is_dataclass(value):
        return _item(value)
    return [_item(item) for item in value]
