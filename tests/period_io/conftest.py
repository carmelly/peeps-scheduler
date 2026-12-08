import shutil
from pathlib import Path
import pytest

FIXTURES = Path(__file__).parent / "fixtures"
GOLDEN_MASTER = Path(__file__).parent.parent / "golden_master_2025_09_sanitized"

# Period name -> source folder. The folder name gives the year to the loader.
PERIOD_SOURCES = {
    "2025-09": GOLDEN_MASTER,
    "2026-06": FIXTURES / "2026-06",
}


@pytest.fixture
def period_root(tmp_path):
    """A root folder that holds a copy of each fixture period."""
    root = tmp_path / "source"
    for period, source in PERIOD_SOURCES.items():
        shutil.copytree(source, root / period)
    return root
