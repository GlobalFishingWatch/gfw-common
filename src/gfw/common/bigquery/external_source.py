"""Module with the description of the files that back an external BigQuery table."""

import re

from dataclasses import dataclass, fields
from typing import Optional

from google.cloud import bigquery

from .difference import Difference, compare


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

    hive_partition_keys: Optional[dict[str, str]] = None
    """Hive partition keys and their types, in the order of the path.

    For example ``{'event_date': 'DATE', 'event_hour': 'INT64'}``. If given, the hive partitioning
    mode is ``CUSTOM`` and BigQuery does not list the files to infer the keys, which is slow and
    times out when there are many. If not given, the mode is ``AUTO``.
    Requires :attr:`hive_partition_uri_prefix`.
    """

    def to_external_config(
        self,
        autodetect: bool = False,
        require_partition_filter: bool = False,
    ) -> bigquery.ExternalConfig:
        """Returns the BigQuery external configuration.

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
            return external_config

        hive_options = bigquery.HivePartitioningOptions()
        hive_options.mode = "AUTO"
        hive_options.source_uri_prefix = self.hive_partition_uri_prefix
        hive_options.require_partition_filter = require_partition_filter

        if self.hive_partition_keys:
            keys = "/".join(f"{{{k}:{t}}}" for k, t in self.hive_partition_keys.items())
            hive_options.mode = "CUSTOM"
            hive_options.source_uri_prefix = (
                self.hive_partition_uri_prefix.rstrip("/") + "/" + keys
            )

        external_config.hive_partitioning = hive_options

        return external_config

    def to_patch_config(self, require_partition_filter: bool = False) -> bigquery.ExternalConfig:
        """Returns the external configuration to update an existing table with.

        Same as :meth:`to_external_config`, but if the source is not hive partitioned, the hive
        partitioning options are sent as ``null``. BigQuery treats a missing field in an update
        as "keep it", so without it the hive partitioning of the table would not be removed.

        Args:
            require_partition_filter:
                Whether queries must filter on a hive partition key.

        Returns:
            The external configuration.
        """
        config = self.to_external_config(require_partition_filter=require_partition_filter)
        if config.hive_partitioning is None:
            config._properties["hivePartitioningOptions"] = None

        return config

    @classmethod
    def from_external_config(cls, config: bigquery.ExternalConfig) -> "ExternalSource":
        """Builds the source that describes an existing external configuration.

        Args:
            config:
                The external configuration of an existing table.

        Returns:
            The source. The inverse of :meth:`to_external_config`.
        """
        prefix = None
        keys = None

        hive = config.hive_partitioning
        if hive is not None:
            prefix = hive.source_uri_prefix

        if hive is not None and hive.mode == "CUSTOM":
            # "gs://b/p/{k1:T1}/{k2:T2}" -> "gs://b/p/" and {"k1": "T1", "k2": "T2"}
            prefix, _, rest = prefix.partition("{")
            keys = dict(re.findall(r"(\w+):(\w+)", rest))

        return cls(
            source_uris=list(config.source_uris or []),
            source_format=config.source_format,
            hive_partition_uri_prefix=prefix,
            hive_partition_keys=keys,
        )

    def differences(self, existing: bigquery.ExternalConfig) -> dict[str, Difference]:
        """Compares an existing external configuration with this source.

        Both are normalized the same way, so that e.g. a prefix with and without a trailing
        slash do not differ in ``CUSTOM`` mode, where BigQuery stores it with one.

        Args:
            existing:
                The external configuration of the existing table.

        Returns:
            The differences, keyed by ``external.<field>``. Empty if there are none.
        """
        expected = ExternalSource.from_external_config(self.to_external_config())
        actual = ExternalSource.from_external_config(existing)

        differences: dict[str, Difference] = {}
        for f in fields(self):
            compare(
                differences,
                f"external.{f.name}",
                getattr(actual, f.name),
                getattr(expected, f.name),
            )

        return differences
