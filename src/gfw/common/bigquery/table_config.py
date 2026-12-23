"""Abstract base class for BigQuery table configuration.

Defines the TableConfig dataclass with common BigQuery table parameters,
including schema, partitioning, clustering, and optional description support.

The schema is read from :attr:`TableConfig.schema_file`, in the package of the subclass.
Subclasses override :attr:`TableConfig.schema` to adjust it.

Every events table (gaps, encounters, loitering, etc.) has the same base columns, shipped with
this package. With :class:`EventsTableConfig`, each pipeline only declares the columns of its
own event type, which can then be used to filter and cluster the table.
"""

from abc import ABC
from dataclasses import dataclass, field
from datetime import date
from functools import cached_property
from typing import Any, Optional, Sequence, Tuple

from gfw.common.resources import SCHEMAS_FOLDER, load_schema, top_level_package

from .external_source import ExternalSource
from .table_description import EmptyTableDescription, TableDescription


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
    for column in schema:
        if column["name"] == "regions_mean_position":
            column["fields"] = [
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
class TableConfig(ABC):
    """Abstract base class for BigQuery table configuration."""

    SCHEMAS_FOLDER = SCHEMAS_FOLDER
    """Folder of :attr:`schema_file`, relative to the top-level package of the subclass."""

    table_id: str
    """Fully qualified BigQuery table ID."""

    schema_file: str
    """Name of the JSON file defining the schema, in :attr:`SCHEMAS_FOLDER`."""

    description: TableDescription = field(default_factory=EmptyTableDescription)
    """:class:`~gfw.common.bigquery.TableDescription` for the table metadata.

    Defaults to an :class:`~gfw.common.bigquery.EmptyTableDescription` (no description).
    """

    partition_type: str = "DAY"
    """Type of partitioning to apply (e.g., ``DAY``, ``MONTH``)."""

    partition_field: Optional[str] = None
    """Field used for partitioning (optional)."""

    clustering_fields: Optional[Tuple[str, ...]] = None
    """Optional tuple of fields for clustering."""

    require_partition_filter: bool = False
    """Whether queries over the table must filter on the partition field.

    For an external table, whether queries must filter on a hive partition key.
    """

    external: Optional[ExternalSource] = None
    """Files that back the table, if it is an external table. None for a native table."""

    @cached_property
    def schema(self) -> list[dict[str, str]]:
        """Returns the schema of the table.

        Reads :attr:`schema_file` from :attr:`SCHEMAS_FOLDER`, in the top-level package of the
        subclass (e.g. ``pipe_gaps/assets/schemas``). Override this to adjust the schema,
        starting from ``super().schema``.

        For an external table, the hive partition keys follow the columns of the files, as they
        are in the table once BigQuery has added them. :meth:`BigQueryHelper.create_table
        <gfw.common.bigquery.BigQueryHelper.create_table>` leaves them out when creating it.
        """
        schema = load_schema(top_level_package(type(self)), self.schema_file, self.SCHEMAS_FOLDER)
        if self.external is None:
            return schema

        return [*schema, *(self.external.hive_partition_keys or [])]

    def to_bigquery_params(self, include_description: bool = True) -> dict[str, Any]:
        """Returns parameters for BigQuery table creation or write operations.

        This dictionary is intended to be unpacked as keyword arguments into
        :meth:`BigQueryHelper.create_table <gfw.common.bigquery.BigQueryHelper.create_table>`.

        Args:
            include_description:
                Whether to include the formatted description string.

        Returns:
            A dictionary of parameters suitable for BigQuery operations.
        """
        external_config = None
        if self.external is not None:
            external_config = self.external.to_external_config(
                require_partition_filter=self.require_partition_filter
            )

        bigquery_params = {
            "table": self.table_id,
            "schema": self.schema,
            "partition_type": self.partition_type,
            "partition_field": self.partition_field,
            "clustering_fields": self.clustering_fields,
            "require_partition_filter": self.require_partition_filter,
            "external_config": external_config,
        }

        description = self.render_description()
        if include_description and description:
            bigquery_params["description"] = description

        return bigquery_params

    def render_description(self) -> str:
        """Returns the rendered description, or an empty string if there is none."""
        return self.description.render()

    def delete_query(self, start_date: date, end_date: Optional[date] = None) -> str:
        """Returns the query to perform when deleting records from this table."""
        raise NotImplementedError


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
