"""Round trip over the real periods of `peeps-data`: the merge gate of the IO adapters.

Every period of the current format must load, and every period that loads must come
back identical through load, `save_period` and load. The run saves into a temp folder
and only reads `peeps-data`. It is skipped when `peeps-data` is absent (a worktree has
no checkout; point `PEEPS_DATA_ROOT` at the `original` folder of another checkout).
"""

import os
from pathlib import Path
import pytest
from peeps_scheduler.period_io.files import FilePeriodLoader, FilePeriodSaver
from peeps_scheduler.period_io.snapshot import period_snapshot
from peeps_scheduler.validation.errors import FileValidationError, MultiFileValidationError

pytestmark = [pytest.mark.integration, pytest.mark.slow]

REPO_ROOT = Path(__file__).resolve().parents[2]
DATA_ROOT = Path(os.environ.get("PEEPS_DATA_ROOT") or REPO_ROOT / "peeps-data" / "original")

# Folders that do not load, each for a reason that is not a defect of this layer.
# The backfill owns the legacy folders ("Backfill the period history into the database").
NOT_LOADABLE = {
    "2025-03-08": "old file: members.csv has no Active or Date Joined column",
    "2025-03-08--04-05": "old file: members.csv has no Active or Date Joined column",
    "2025-05": "old file: empty Date Joined cells",
    "2025-06": "old file: empty Date Joined cells",
    "2025-07": "old file: empty Date Joined cells",
    "2025-09": "old file: empty Date Joined cells",
    "2025-09-fixed": "old file: empty Date Joined cells",
    "2025-10": "old file: topic votes in responses, no period_config.json",
    "2025-11": "old file: availability names an event that has no event row",
}


def _real_periods() -> list[str]:
    if not DATA_ROOT.is_dir():
        return []
    return sorted(path.name for path in DATA_ROOT.iterdir() if path.is_dir())


def _load(root: Path, period: str):
    return FilePeriodLoader(root).load(period, require_responses=False)


@pytest.mark.skipif(not DATA_ROOT.is_dir(), reason=f"no peeps-data at {DATA_ROOT}")
@pytest.mark.parametrize("period", _real_periods())
def test_real_period_round_trips(period, tmp_path):
    if not (DATA_ROOT / period / "members.csv").is_file():
        pytest.skip(f"{period}: no members.csv, so not a period (left by old test runs)")
    try:
        original = _load(DATA_ROOT, period)
    except (FileValidationError, MultiFileValidationError, FileNotFoundError, ValueError) as exc:
        if period in NOT_LOADABLE:
            pytest.skip(f"{period}: {NOT_LOADABLE[period]}")
        raise AssertionError(f"{period} is not in NOT_LOADABLE but does not load: {exc}") from exc

    FilePeriodSaver(tmp_path).save_period(period, original)
    reloaded = _load(tmp_path, period)

    assert period_snapshot(reloaded) == period_snapshot(original)
