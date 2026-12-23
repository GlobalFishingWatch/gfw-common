"""BigQuery schemas shipped with gfw-common."""

from typing import Any

from gfw.common.resources import load_schema


def get_schema(filename: str) -> list[dict[str, Any]]:
    """Returns a BigQuery schema shipped with gfw-common.

    Args:
        filename:
            The name of the JSON file, e.g. ``"events.json"``.

    Returns:
        The fields of the schema, as BigQuery field dicts.
    """
    return load_schema("gfw.common", filename)
