"""Shared schema of the events tables.

Every events table (gaps, encounters, loitering, etc.) has the same base columns, shipped with
this package. Each pipeline adds the columns of its own event type, which can then be used to
filter and cluster the table.
"""

from dataclasses import dataclass
from functools import cached_property
from typing import Any, Sequence

from gfw.common.resources import load_schema

from .table_config import TableConfig


BASE_SCHEMA_PACKAGE = "gfw.common"
BASE_SCHEMA_FILE = "events.json"


def events_base_schema(regions: Sequence[dict[str, str]] = ()) -> list[dict[str, Any]]:
    """Returns the columns that every events table has.

    Args:
        regions:
            Rows with ``name`` and ``description`` keys, one for each field of the
            ``regions_mean_position`` record.

    Returns:
        The fields of the base schema, as BigQuery field dicts.
    """
    schema = load_schema(BASE_SCHEMA_PACKAGE, BASE_SCHEMA_FILE)
    for field in schema:
        if field["name"] == "regions_mean_position":
            field["fields"] = [
                {
                    "name": region["name"],
                    "type": "STRING",
                    "mode": "REPEATED",
                    "description": region["description"],
                }
                for region in regions
            ]

    return schema


@dataclass
class EventsTableConfig(TableConfig):
    """Base class for the configuration of an events table.

    The schema is the base columns of :func:`events_base_schema` followed by the columns in
    :attr:`~TableConfig.schema_file`, which holds only the ones of the event type and lives in
    the package of the subclass.
    """

    regions: Sequence[dict[str, str]] = ()
    """Rows with ``name`` and ``description`` keys, one for each field of the
    ``regions_mean_position`` record.
    """

    @cached_property
    def schema(self) -> list[dict[str, Any]]:
        """Returns the base columns followed by the ones of the event type."""
        return [*events_base_schema(self.regions), *super().schema]
