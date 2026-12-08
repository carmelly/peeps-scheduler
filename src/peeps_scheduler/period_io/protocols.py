"""Interfaces between the scheduler and the storage of a period."""

from typing import Protocol, runtime_checkable
from peeps_scheduler.models import EventSequence, Peep
from peeps_scheduler.validation.period import PeriodData


@runtime_checkable
class PeriodLoader(Protocol):
    """Loads one period as domain objects."""

    def load(
        self,
        period: str,
        *,
        require_responses: bool = True,
        require_attendance: bool = False,
    ) -> PeriodData:
        """Load and validate a period.

        Raises FileNotFoundError when the period or a required part is missing,
        and FileValidationError when the stored data is invalid.
        """
        ...


@runtime_checkable
class PeriodSaver(Protocol):
    """Persists the inputs and outputs of one period."""

    def save_period(self, period: str, data: PeriodData) -> None:
        """Persist every input of a period, and its results when present."""
        ...

    def save_results(self, period: str, sequence: EventSequence) -> None:
        """Persist the chosen sequence of a scheduler run."""
        ...

    def save_updated_members(self, period: str, peeps: list[Peep]) -> None:
        """Persist the members after apply-results."""
        ...
