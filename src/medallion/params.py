"""Read notebook parameters (job parameters arrive as widgets)."""

import re

_IDENTIFIER = re.compile(r"^[A-Za-z0-9_]+$")


def get_param(dbutils, name: str, default: str) -> str:
    """Declare a text widget with a default and return its value.

    Job parameters override the default when the notebook runs as a job task, so the
    same notebook works interactively (defaults) and in the scheduled job.
    """
    dbutils.widgets.text(name, default)
    return dbutils.widgets.get(name).strip()


def identifier(value: str) -> str:
    """Validate a catalog, schema or group name before it is put into SQL."""
    if not _IDENTIFIER.match(value):
        raise ValueError(f"Not a valid identifier: {value!r}")
    return value
