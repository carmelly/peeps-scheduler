"""Write form_spec.json, the input of the Apps Script that builds the availability form."""

import json
from datetime import datetime
from pathlib import Path
from peeps_scheduler.form_template import build_form_items
from peeps_scheduler.period_io import PeriodLoader
from peeps_scheduler.validation.period import PeriodData

FORM_DEFAULTS_FILE = "form_defaults.json"
FORM_SPEC_FILE = "form_spec.json"
FORM_DESCRIPTION = (
    "This form collects your availability for Novice Peeps™ sessions. "
    "Our scheduling tool will create the best lineup possible, aiming to include as many "
    "people as possible while rotating spots fairly.\n\n"
    "As always, please submit this form even if you have no availability. "
    "This keeps you active in our system and increases your priority for future months."
)
VOTE_NOTE = (
    "NOTE: This form also includes a vote on future deep-dive topics. "
    "Please vote even if you have no availability."
)


def build_form_spec(data: PeriodData, period: str, destination_sheet_id: str) -> dict:
    """Return the form of this period as plain data: title, description, settings, items."""
    month = datetime.strptime(period[:7], "%Y-%m")
    title = f"Novice Peeps Availability - {month:%B %Y}"
    items = [
        {
            "type": item.kind,
            "title": item.title,
            "helpText": item.help_text,
            "required": item.required,
            "options": list(item.options),
            "maxSelect": item.max_select,
        }
        for item in build_form_items(data)
    ]
    description = FORM_DESCRIPTION
    if data.future_topics:
        description += "\n\n" + VOTE_NOTE
    return {
        "title": title,
        "description": description,
        "collectEmail": True,
        "allowResponseEdits": True,
        "destinationSheetId": destination_sheet_id,
        "items": items,
    }


def _default_sheet_id(data_root: Path) -> str:
    defaults_file = data_root / FORM_DEFAULTS_FILE
    if not defaults_file.exists():
        raise FileNotFoundError(
            f"{FORM_DEFAULTS_FILE} not found at {defaults_file}; it holds destination_sheet_id, the id of the master response Sheet"
        )

    defaults = json.loads(defaults_file.read_text(encoding="utf-8"))
    if "destination_sheet_id" not in defaults:
        raise ValueError(f"{FORM_DEFAULTS_FILE} at {defaults_file} has no destination_sheet_id")
    return defaults["destination_sheet_id"]


def write_form_spec(
    period: str,
    loader: PeriodLoader,
    data_root: Path,
    out: Path | None = None,
    apps_script_dir: Path | None = None,
    sheet_id: str | None = None,
) -> Path:
    """Load the period, build its spec and write it; return the written path.

    `sheet_id` replaces the destination Sheet of form_defaults.json, for a test run.
    """
    if sheet_id is None:
        sheet_id = _default_sheet_id(data_root)

    data = loader.load(period, require_responses=False)
    spec = build_form_spec(data, period, sheet_id)

    if out is None:
        out = data_root / period / FORM_SPEC_FILE
    out.parent.mkdir(parents=True, exist_ok=True)

    out.write_text(json.dumps(spec, indent=2), encoding="utf-8")

    if apps_script_dir is not None and apps_script_dir.exists():
        script_file = apps_script_dir / "form_spec.js"
        script_content = "const FORM_SPEC = " + json.dumps(spec, indent=2) + ";\n"
        script_file.write_text(script_content, encoding="utf-8")

    return out
