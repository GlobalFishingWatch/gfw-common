"""Abstract base class for BigQuery table configuration.

Defines the TableConfig dataclass with common BigQuery table parameters,
including schema, partitioning, clustering, and optional description support.

The schema is read from :attr:`TableConfig.schema_file`, in the package of the subclass.
Subclasses override :attr:`TableConfig.schema` to adjust it.
"""

from abc import ABC
from dataclasses import dataclass, field
from datetime import date
from functools import cached_property
from typing import Any, ClassVar, Optional, Tuple

from google.cloud import bigquery

from gfw.common.resources import SCHEMAS_FOLDER, load_schema, top_level_package

from .difference import Difference, compare
from .external_source import ExternalSource
from .table_description import EmptyTableDescription, TableDescription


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

    EXTERNAL_RECREATE_ON: ClassVar[tuple[str, ...]] = (
        "external.source_uris",
        "external.source_format",
        "external.hive_partition_uri_prefix",
        "external.hive_partition_keys",
        "schema",
    )
    """Differences that make an existing external table be recreated, if the caller allows it.

    Everything else (e.g. the description) can be updated in place.
    """

    NATIVE_RECREATE_ON: ClassVar[tuple[str, ...]] = ()
    """Same as :attr:`EXTERNAL_RECREATE_ON`, for a native table.

    Empty because recreating a native table deletes its data. Recreating it with
    :meth:`BigQueryHelper.ensure_table <gfw.common.bigquery.BigQueryHelper.ensure_table>` does not
    keep its policies either, unlike ``allow_table_recreation`` in
    :meth:`BigQueryHelper.run_query <gfw.common.bigquery.BigQueryHelper.run_query>`.
    """

    @cached_property
    def schema(self) -> list[dict[str, str]]:
        """Returns the schema of the table.

        Reads :attr:`schema_file` from :attr:`SCHEMAS_FOLDER`, in the top-level package of the
        subclass (e.g. ``pipe_gaps/assets/schemas``). Override this to adjust the schema,
        starting from ``super().schema``.
        """
        return load_schema(top_level_package(type(self)), self.schema_file, self.SCHEMAS_FOLDER)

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

    @property
    def recreate_on(self) -> tuple[str, ...]:
        """Keys of :meth:`differences` that make an existing table be recreated.

        A key matches if it starts with one of these, e.g. ``schema`` matches ``schema.id``.
        """
        if self.external is None:
            return self.NATIVE_RECREATE_ON

        return self.EXTERNAL_RECREATE_ON

    def differences(self, table: bigquery.Table) -> dict[str, Difference]:
        """Compares an existing table with this config.

        The fields the table has and the schema does not (e.g. the hive partition keys) are
        not differences. Neither are the fields only the schema has. The labels are not compared,
        because the config does not have them.

        Args:
            table:
                The existing BigQuery table.

        Returns:
            The differences, keyed by the name of the config attribute (``schema.<field>``
            for the fields of the schema, and ``external.<field>`` for the external source).
            Empty if there are none.
        """
        differences: dict[str, Difference] = {}

        description = self.render_description()
        if description:
            compare(differences, "description", table.description, description)

        existing_types = {f.name: _normalize_type(f.field_type) for f in table.schema}
        for schema_field in self.schema:
            existing_type = existing_types.get(schema_field["name"])
            if existing_type is not None:
                compare(
                    differences,
                    f"schema.{schema_field['name']}",
                    existing_type,
                    _normalize_type(schema_field["type"]),
                )

        if self.external is not None:
            self._external_differences(table, differences)

            return differences

        partitioning = None
        if table.time_partitioning is not None:
            partitioning = (table.time_partitioning.type_, table.time_partitioning.field)

        expected_partitioning = None
        if self.partition_field is not None:
            expected_partitioning = (self.partition_type, self.partition_field)

        compare(differences, "partitioning", partitioning, expected_partitioning)
        compare(
            differences,
            "clustering_fields",
            list(table.clustering_fields or []),
            list(self.clustering_fields or []),
        )
        compare(
            differences,
            "require_partition_filter",
            bool(table.require_partition_filter),
            self.require_partition_filter,
        )

        return differences

    def _external_differences(
        self, table: bigquery.Table, differences: dict[str, Difference]
    ) -> None:
        existing = table.external_data_configuration
        if existing is None:
            differences["external"] = Difference(actual=None, expected=self.external)

            return

        differences.update(self.external.differences(existing))

        hive = existing.hive_partitioning
        if hive is not None:
            compare(
                differences,
                "require_partition_filter",
                bool(hive.require_partition_filter),
                self.require_partition_filter,
            )

    def render_description(self) -> str:
        """Returns the rendered description, or an empty string if there is none."""
        return self.description.render()

    def delete_query(self, start_date: date, end_date: Optional[date] = None) -> str:
        """Returns the query to perform when deleting records from this table."""
        raise NotImplementedError


_TYPE_ALIASES = {"INT64": "INTEGER", "FLOAT64": "FLOAT", "BOOL": "BOOLEAN", "STRUCT": "RECORD"}


def _normalize_type(field_type: str) -> str:
    """Returns the legacy name BigQuery reports for a type, e.g. ``INTEGER`` for ``INT64``."""
    return _TYPE_ALIASES.get(field_type, field_type)
