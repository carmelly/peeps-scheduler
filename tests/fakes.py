"""Test doubles for the period loader and saver interfaces."""


class RecordingPeriodSaver:
    """A PeriodSaver that records each call instead of persisting."""

    def __init__(self):
        self.calls = []

    def save_period(self, period, data):
        self.calls.append(("save_period", period, data))

    def save_results(self, period, sequence):
        self.calls.append(("save_results", period, sequence))

    def save_updated_members(self, period, peeps):
        self.calls.append(("save_updated_members", period, peeps))


class StaticPeriodLoader:
    """A PeriodLoader that returns one PeriodData, or raises one error."""

    def __init__(self, data=None, error=None):
        self.data = data
        self.error = error
        self.calls = []

    def load(self, period, *, require_responses=True, require_attendance=False):
        self.calls.append((period, require_responses, require_attendance))
        if self.error is not None:
            raise self.error
        return self.data
