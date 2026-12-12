"""Validation error handling and wrapping."""

import functools
from pydantic import ValidationError
from pydantic_core import InitErrorDetails, PydanticCustomError

MAX_ERRORS_DISPLAYED = 10


class CheckFailures(ValueError):
    """A check found several independent problems; each is reported on its own."""

    def __init__(self, messages: list[str]):
        self.messages = list(messages)
        super().__init__("; ".join(self.messages))


class CrossFileError(CheckFailures):
    """A check that compares several files failed; `files` names them."""

    def __init__(self, files: list[str], message: str | list[str]):
        super().__init__([message] if isinstance(message, str) else message)
        self.files = list(files)


def _messages_of(exc: ValueError) -> list[str]:
    return exc.messages if isinstance(exc, CheckFailures) else [str(exc)]


def in_files(*files: str):
    """Decorate a cross-file check so its ValueError names the files it compares."""

    def decorator(check):
        @functools.wraps(check)
        def wrapper(*args, **kwargs):
            try:
                return check(*args, **kwargs)
            except CrossFileError:
                raise
            except ValueError as exc:
                raise CrossFileError(list(files), _messages_of(exc)) from exc

        return wrapper

    return decorator


class ErrorCollector:
    """Run checks and report every failure at once.

    `raise_if_any` raises one ValidationError with one line per failure. Raised inside a
    validator, pydantic reports each line as its own error; `ctx["files"]` names the
    files of a cross-file failure.
    """

    def __init__(self):
        self._lines: list[InitErrorDetails] = []

    def run(self, check, *args, **kwargs) -> bool:
        """Run one check; return False when it failed."""
        try:
            check(*args, **kwargs)
        except ValueError as exc:
            files = exc.files if isinstance(exc, CrossFileError) else []
            for message in _messages_of(exc):
                self.fail(message, files)
            return False
        return True

    def fail(self, message: str, files: list[str] = ()) -> None:
        ctx = {"message": message, **({"files": list(files)} if files else {})}
        self._lines.append(
            InitErrorDetails(
                type=PydanticCustomError("check_failed", "{message}", ctx), loc=(), input=None
            )
        )

    def raise_if_any(self, title: str) -> None:
        if self._lines:
            raise ValidationError.from_exception_data(title, self._lines)


class FileValidationError(Exception):
    """Wraps Pydantic ValidationError with file context.

    `errors` limits the report to the errors of the named file or files.
    """

    def __init__(
        self,
        file_path: str,
        validation_error: ValidationError,
        errors: list[dict] | None = None,
    ):
        self.file_path = file_path
        self.validation_error = validation_error
        self._errors = errors
        self.file_errors = [self]

    @classmethod
    def from_groups(cls, file_errors: list["FileValidationError"]) -> "FileValidationError":
        """One error for several file groups; a single group comes back as it is.

        The errors of a combined error carry a `file` key with the path of their group.
        """
        if len(file_errors) == 1:
            return file_errors[0]
        combined = cls(
            ", ".join(file_error.file_path for file_error in file_errors),
            file_errors[0].validation_error,
            errors=[
                {**error, "file": file_error.file_path}
                for file_error in file_errors
                for error in file_error.errors()
            ],
        )
        combined.file_errors = list(file_errors)
        return combined

    def errors(self) -> list[dict]:
        """Return structured access to errors in Pydantic format."""
        if self._errors is not None:
            return self._errors
        return self.validation_error.errors()

    def __str__(self) -> str:
        """Return human-readable format with file context."""
        if len(self.file_errors) > 1:
            return "\n".join(
                [f"Validation errors in {len(self.file_errors)} files:"]
                + [str(file_error) for file_error in self.file_errors]
            )

        lines = [f"Validation failed in {self.file_path}:"]

        # Get all errors
        all_errors = self.errors()

        # Show first MAX_ERRORS_DISPLAYED errors
        for error in all_errors[:MAX_ERRORS_DISPLAYED]:
            # Extract field name and message
            loc = error.get("loc", ())
            msg = error.get("msg", "")

            # Pydantic's loc is the attribute/index path from the root schema to
            # the failing field. The row index is the first int in that path, not
            # necessarily loc[0] or loc[1] - nested wrapper models can add extra
            # non-int segments first (e.g. ("responses", "responses", 5, "Min
            # Interval Days") for a row nested two attributes deep).
            row_index = next((i for i, part in enumerate(loc) if isinstance(part, int)), None)
            if row_index is not None:
                row = loc[row_index]
                field_parts = loc[row_index + 1 :]
                field = ".".join(str(part) for part in field_parts) if field_parts else "unknown"
                lines.append(f"  Row {row}, field '{field}': {msg}")
            else:
                # Genuinely file-level error: no row to point to
                field = ".".join(str(part) for part in loc) if loc else "unknown"
                lines.append(f"  File-level ({field}): {msg}")

        # Add truncation message if needed
        if len(all_errors) > MAX_ERRORS_DISPLAYED:
            remaining = len(all_errors) - MAX_ERRORS_DISPLAYED
            lines.append(f"  ... and {remaining} more error(s)")

        return "\n".join(lines)
