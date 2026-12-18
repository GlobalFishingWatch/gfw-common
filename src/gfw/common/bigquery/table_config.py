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
from typing import Any, Optional, Tuple

from google.cloud import bigquery

from gfw.common.resources import SCHEMAS_FOLDER, load_schema, top_level_package

from .table_description import EmptyTableDescription, TableDescription


@dataclass(frozen=True)
class ExternalSource:
    """Files in GCS that back an external table, optionally hive partitioned.

    Mirrors ``external_data_configuration`` of a BigQuery table.
    """

    source_uris: list[str]
    """GCS URIs of the source files, e.g. ``['gs://bucket/messages/*.parquet']``."""

    hive_partition_uri_prefix: Optional[str] = None
    """URI prefix for hive partitioning, e.g. ``'gs://bucket/messages/'``."""

    hive_partition_keys: Optional[dict[str, str]] = None
    """Hive partition keys and their types, in the order of the path.

    For example ``{'event_date': 'DATE', 'event_hour': 'INT64'}``. If given, the hive partitioning
    mode is ``CUSTOM`` and BigQuery does not list the files to infer the keys, which is slow and
    times out when there are many. If not given, the mode is ``AUTO``.
    Requires :attr:`hive_partition_uri_prefix`.
    """

    def __post_init__(self) -> None:
        """Validates that the hive partition keys come with a prefix."""
        if self.hive_partition_keys and self.hive_partition_uri_prefix is None:
            raise ValueError("hive_partition_keys requires hive_partition_uri_prefix.")

    @property
    def hive_mode(self) -> Optional[str]:
        """Returns the hive partitioning mode, or None if the table is not hive partitioned."""
        if self.hive_partition_uri_prefix is None:
            return None

        if self.hive_partition_keys:
            return "CUSTOM"

        return "AUTO"

    @property
    def hive_source_uri_prefix(self) -> Optional[str]:
        """Returns the hive source URI prefix as BigQuery stores it.

        In ``CUSTOM`` mode it includes the keys, e.g. ``gs://b/p/{k1:TYPE}/{k2:TYPE}``.
        """
        if self.hive_partition_uri_prefix is None:
            return None

        if not self.hive_partition_keys:
            return self.hive_partition_uri_prefix

        keys = "/".join(f"{{{k}:{t}}}" for k, t in self.hive_partition_keys.items())

        return self.hive_partition_uri_prefix.rstrip("/") + "/" + keys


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

    partition_type: Optional[str] = None
    """Type of partitioning to apply (e.g., ``DAY``, ``MONTH``).

    Required when :attr:`partition_field` is set, and not allowed otherwise.
    """

    partition_field: Optional[str] = None
    """Field used for partitioning (optional)."""

    clustering_fields: Optional[Tuple[str, ...]] = None
    """Optional tuple of fields for clustering."""

    require_partition_filter: bool = False
    """Whether queries over the table must filter on the partition field.

    For an external table, whether queries must filter on a hive partition key.
    """

    external: Optional[ExternalSource] = None
    """Files that back the table, if it is an external table. None for a native table.

    An external table cannot have :attr:`partition_field` or :attr:`clustering_fields`,
    because they only apply to native tables.
    """

    def __post_init__(self) -> None:
        """Validates the partitioning and clustering fields."""
        if self.partition_field is not None and self.partition_type is None:
            raise ValueError("partition_type is required when partition_field is set.")

        if self.partition_field is None and self.partition_type is not None:
            raise ValueError("partition_type requires partition_field.")

        if self.external is None:
            return

        if self.partition_field is not None or self.clustering_fields is not None:
            raise ValueError(
                "An external table cannot have partition_field or clustering_fields: "
                "they only apply to native tables."
            )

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
        if self.external is not None:
            raise ValueError(
                "to_bigquery_params is for native tables, use to_external_table_params."
            )

        bigquery_params = {
            "table": self.table_id,
            "schema": self.schema,
            "partition_type": self.partition_type,
            "partition_field": self.partition_field,
            "clustering_fields": self.clustering_fields,
            "require_partition_filter": self.require_partition_filter,
        }

        description = self.render_description()
        if include_description and description:
            bigquery_params["description"] = description

        return bigquery_params

    def to_external_table_params(self, include_description: bool = True) -> dict[str, Any]:
        """Returns parameters for BigQuery external table creation.

        This dictionary is intended to be unpacked as keyword arguments into
        :meth:`BigQueryHelper.create_external_table
        <gfw.common.bigquery.BigQueryHelper.create_external_table>`.

        Args:
            include_description:
                Whether to include the formatted description string.

        Returns:
            A dictionary of parameters suitable for external table creation.

        Raises:
            ValueError: If the table is not an external table.
        """
        external = self._require_external()
        params = {
            "table": self.table_id,
            "schema": self.schema,
            "source_uris": external.source_uris,
            "hive_partition_uri_prefix": external.hive_partition_uri_prefix,
            "hive_partition_keys": external.hive_partition_keys,
            "require_partition_filter": self.require_partition_filter,
        }

        description = self.render_description()
        if include_description and description:
            params["description"] = description

        return params

    def external_table_differences(self, table: bigquery.Table) -> list[str]:
        """Lists how an existing external table differs from this config.

        The fields the table has and the schema does not (e.g. the hive partition keys) are
        not differences. Neither are the fields only the schema has, because they are added to
        the table when updating it. The fields in both must have the same type.

        Args:
            table:
                The existing BigQuery table.

        Returns:
            A description of each difference. Empty if the table has this definition.

        Raises:
            ValueError: If the table is not an external table.
        """
        external = self._require_external()
        data = table.external_data_configuration
        if data is None:
            return ["it is not an external table"]

        differences = []
        if list(data.source_uris or []) != list(external.source_uris):
            differences.append(
                f"source URIs are {list(data.source_uris or [])}, expected {external.source_uris}"
            )

        hive = data.hive_partitioning
        if hive is None and external.hive_mode is not None:
            differences.append("it is not hive partitioned")
        elif hive is not None and external.hive_mode is None:
            differences.append("it is hive partitioned")
        elif hive is not None:
            if hive.mode != external.hive_mode:
                differences.append(f"hive mode is {hive.mode}, expected {external.hive_mode}")

            if hive.source_uri_prefix != external.hive_source_uri_prefix:
                differences.append(
                    f"hive prefix is {hive.source_uri_prefix}, "
                    f"expected {external.hive_source_uri_prefix}"
                )

            if bool(hive.require_partition_filter) != self.require_partition_filter:
                differences.append(
                    f"require_partition_filter is {bool(hive.require_partition_filter)}, "
                    f"expected {self.require_partition_filter}"
                )

        existing_types = {f.name: f.field_type for f in table.schema}
        for schema_field in self.schema:
            existing_type = existing_types.get(schema_field["name"])
            if existing_type is not None and existing_type != schema_field["type"]:
                differences.append(
                    f"field {schema_field['name']} is {existing_type}, "
                    f"expected {schema_field['type']}"
                )

        return differences

    def _require_external(self) -> ExternalSource:
        if self.external is None:
            raise ValueError(f"{self.table_id} is not an external table.")

        return self.external

    def render_description(self) -> str:
        """Returns the rendered description, or an empty string if there is none."""
        return self.description.render()

    def delete_query(self, start_date: date, end_date: Optional[date] = None) -> str:
        """Returns the query to perform when deleting records from this table."""
        raise NotImplementedError
