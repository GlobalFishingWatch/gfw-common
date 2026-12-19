"""Module with the description of the files that back an external BigQuery table."""

from dataclasses import dataclass
from typing import Optional

from google.cloud import bigquery


@dataclass(frozen=True)
class ExternalSource:
    """Files in GCS that back an external table, optionally hive partitioned.

    Builds the :class:`~google.cloud.bigquery.ExternalConfig` that BigQuery expects in
    ``external_data_configuration``.
    """

    source_uris: list[str]
    """GCS URIs of the source files, e.g. ``['gs://bucket/messages/*.parquet']``."""

    source_format: str = bigquery.ExternalSourceFormat.PARQUET
    """The format of the source files."""

    hive_partition_uri_prefix: Optional[str] = None
    """URI prefix for hive partitioning, e.g. ``'gs://bucket/messages/'``."""

    hive_partition_keys: Optional[list[dict[str, str]]] = None
    """Hive partition keys, as a small schema: fields with a ``name`` and a ``type``, and
    optionally a ``description``, in the order of the path.

    For example ``[{'name': 'event_date', 'type': 'DATE', 'description': 'The date.'}]``. If
    given, the hive partitioning mode is ``CUSTOM`` and BigQuery does not list the files to infer
    the keys, which is slow and times out when there are many. If not given, the mode is ``AUTO``.
    Requires :attr:`hive_partition_uri_prefix`.

    BigQuery adds a column for each key to the table, with no description. The descriptions
    are set with :meth:`TableConfig.schema_with_hive_keys
    <gfw.common.bigquery.TableConfig.schema_with_hive_keys>`.
    """

    def to_external_config(
        self,
        autodetect: bool = False,
        require_partition_filter: bool = False,
    ) -> bigquery.ExternalConfig:
        """Returns the BigQuery external configuration.

        It can be used to create a table and to update an existing one.

        Args:
            autodetect:
                Whether BigQuery infers the schema from the files.

            require_partition_filter:
                Whether queries must filter on a hive partition key.
                Only has effect if the table is hive partitioned.

        Returns:
            The external configuration.

        Raises:
            ValueError: If :attr:`hive_partition_keys` is given without
                :attr:`hive_partition_uri_prefix`.
        """
        external_config = bigquery.ExternalConfig(self.source_format)
        external_config.source_uris = self.source_uris
        external_config.autodetect = autodetect

        if self.hive_partition_keys and self.hive_partition_uri_prefix is None:
            raise ValueError("hive_partition_keys requires hive_partition_uri_prefix.")

        if self.hive_partition_uri_prefix is None:
            # BigQuery keeps what an update leaves out, so without an explicit null, updating
            # a table to a source that is not hive partitioned would not remove its hive options.
            external_config._properties["hivePartitioningOptions"] = None

            return external_config

        hive_options = bigquery.HivePartitioningOptions()
        hive_options.mode = "AUTO"
        hive_options.source_uri_prefix = self.hive_partition_uri_prefix
        hive_options.require_partition_filter = require_partition_filter

        if self.hive_partition_keys:
            keys = "/".join(f"{{{k['name']}:{k['type']}}}" for k in self.hive_partition_keys)
            hive_options.mode = "CUSTOM"
            hive_options.source_uri_prefix = (
                self.hive_partition_uri_prefix.rstrip("/") + "/" + keys
            )

        external_config.hive_partitioning = hive_options

        return external_config
