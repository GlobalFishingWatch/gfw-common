"""Contains BigQueryHelper, a wrapper with extended functionality for bigquery.Client."""

import logging

from dataclasses import dataclass
from functools import cached_property
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, Optional, Sequence, Union
from unittest import mock

from google.api_core import retry
from google.api_core.exceptions import NotFound, PreconditionFailed, RetryError
from google.cloud import bigquery
from google.cloud.bigquery import WriteDisposition
from jinja2 import Environment, FileSystemLoader, StrictUndefined

from .difference import Difference
from .external_source import ExternalSource
from .schema import Schema
from .table_config import TableConfig


logger = logging.getLogger(__name__)

# BigQuery rejects a table update with 412 when the table changed after it was read. That
# happens when another job writes the same table in between, so the update is read again and
# retried. Once the retries run out, the last 412 is raised as it is.
_RETRY_ON_PRECONDITION_FAILED = retry.Retry(
    predicate=retry.if_exception_type(PreconditionFailed),
    initial=1.0,
    maximum=10.0,
    timeout=120.0,
    on_error=lambda exc: logger.warning(
        f"Table changed while updating its metadata, retrying: {exc}"
    ),
)


class TableUpdateError(Exception):
    """Raised when a table still differs from its config after updating it."""


class TableRecreationError(Exception):
    """Raised when a table can't be safely dropped and recreated."""


@dataclass
class QueryResult:
    """Wrapper around :class:`bigquery.job.QueryJob` with access to results.

    This class encapsulates :attr:`query_job` and :attr:`row_iterator` instances,
    exposing rows via iteration and providing convenience methods like
    :meth:`iter_as_dicts` and :meth:`tolist`.

    Args:
        query_job:
            The original :class:`~bigquery.job.QueryJob`, which can be used to access
            job metadata such as session IDs, job statistics, and more.

        row_iterator:
            The :class:`~bigquery.table.RowIterator` returned by the query job.

    Example:
        .. code-block:: python

            result = bq_client.run_query("SELECT * FROM my_table")

            # Iterate raw rows
            for row in result:
                print(row)

            # Iterate as dicts
            for row in result.iter_as_dicts():
                print(row)

            # Materialize
            rows = result.tolist()
            rows_as_dicts = result.tolist(as_dicts=True)

            # Access job metadata
            print(result.query_job.job_id)
            print(result.session_id)
    """

    query_job: bigquery.job.QueryJob
    """The encapsulated :class:`~bigquery.job.QueryJob` instance."""

    row_iterator: bigquery.table.RowIterator
    """The :class:`~bigquery.table.RowIterator` returned by the query job."""

    def __len__(self) -> int:
        """Returns the total number of rows in the result."""
        return self.row_iterator.total_rows

    def __iter__(self) -> Iterator[bigquery.table.Row]:
        """Iterates over raw :class:`~bigquery.table.Row` objects."""
        return iter(self.row_iterator)

    def __next__(self) -> bigquery.table.Row:
        """Returns the next raw :class:`~bigquery.table.Row`."""
        return next(self.row_iterator)

    @property
    def session_id(self) -> Optional[str]:
        """Returns the ``session_id`` of the job, or ``None`` if not available."""
        session_info = self.query_job.session_info
        if session_info is not None:
            return session_info.session_id
        return None

    def iter_as_dicts(self) -> Iterator[Dict[str, Any]]:
        """Iterates over rows as dictionaries."""
        for row in self:
            yield dict(row.items())

    def tolist(self, as_dicts: bool = False) -> List[Union[bigquery.table.Row, Dict[str, Any]]]:
        """Materializes all rows into a list.

        Args:
            as_dicts:
                If True, rows are converted to dictionaries.
                Defaults to False.

        Returns:
            A list of :class:`~bigquery.table.Row` objects, or dictionaries if ``as_dicts=True``.
        """
        if as_dicts:
            return list(self.iter_as_dicts())

        return list(self)


class BigQueryHelper:
    """Wrapper around :class:`bigquery.Client` with extended functionality.

    Args:
        client_factory:
            A callable to create bigquery client objects.
            Defaults to the canonical :class:`bigquery.Client` factory.

        dry_run:
            If True, queries jobs will be run in dry run mode.
            For more information, check `bigquery documentation
            <https://cloud.google.com/bigquery/docs/reference/rest/v2/Job#JobConfiguration.FIELDS.dry_run>`_.

        **kwargs:
            Extra keyword arguments to be passed to the provided ``client_factory``.
    """

    def __init__(
        self,
        client_factory: Callable[..., bigquery.client.Client] = bigquery.client.Client,
        dry_run: bool = False,
        **kwargs: Any,
    ) -> None:
        """Initializes BigQueryHelper instance."""
        self._client_factory = client_factory
        self._dry_run = dry_run
        self._kwargs = kwargs

    @classmethod
    def mocked(cls, **kwargs: Any) -> "BigQueryHelper":
        """Returns a :class:`BigQueryHelper` instance with a mocked client."""
        return cls(client_factory=cls.get_client_factory(mocked=True), **kwargs)

    @classmethod
    def get_client_factory(cls, mocked: bool = False) -> Callable[..., bigquery.Client]:
        """Returns a factory for :class:`bigquery.Client` objects."""

        def bigquery_client_mock_factory(
            project: Optional[str] = None, **kwargs: Any
        ) -> bigquery.Client:
            client = mock.create_autospec(
                bigquery.Client, project=project, instance=True, **kwargs
            )
            # Not in the spec, as it's set in Client.__init__. Used to list row access policies:
            # a mocked table has none.
            client._connection = mock.MagicMock()
            client._connection.api_request.return_value = {}
            return client

        if mocked:
            return bigquery_client_mock_factory

        return bigquery.client.Client

    @cached_property
    def client(self) -> bigquery.client.Client:
        """Returns the instance of :class:`bigquery.Client` to be used."""
        query_job = bigquery.job.QueryJobConfig()
        query_job.dry_run = self._dry_run

        if query_job.dry_run:
            logger.warning("*** Running Query Jobs as DRY RUN ***.")

        return self._client_factory(default_query_job_config=query_job, **self._kwargs)

    def end_session(self, session_id: str) -> None:
        """Terminates session with given ``session_id``."""
        query_job = self.client.query(f"CALL BQ.ABORT_SESSION('{session_id}')")
        _ = query_job.result()

    def create_table(
        self,
        table: str,
        description: str = "",
        schema: Optional[Sequence[Union[Dict[str, str], bigquery.SchemaField]]] = None,
        partition_field: Optional[str] = None,
        partition_type: str = bigquery.table.TimePartitioningType.DAY,
        clustering_fields: Optional[list[str]] = None,
        require_partition_filter: bool = False,
        labels: Optional[dict[str, str]] = None,
        external_config: Optional[bigquery.ExternalConfig] = None,
        replace: bool = False,
        **kwargs: Any,
    ) -> bigquery.table.Table:
        """Creates a BigQuery table, native or external.

        The table is external if ``external_config`` is given, as in BigQuery, where an external
        table is a table with an external data configuration.

        Args:
            table:
                Table name like ``dataset.table``.

            description:
                Text to include in the table's description field.

            schema:
                Schema of the table.

            partition_field:
                Name of field to use for time partitioning.

            partition_type:
                The type of partitioning to use (e.g., ``DAY``, ``HOUR``).
                Defaults to ``DAY``.

            clustering_fields:
                A list of fields to use for clustering the BigQuery table (optional).

            require_partition_filter:
                Whether queries over the table must filter on the partition field.
                Only has effect when ``partition_field`` is set. Ignored for an external
                table, where the filter is set in ``external_config``.

            labels:
                Dictionary of labels to audit costs.

            external_config:
                External data configuration, which makes the table external. See
                :meth:`ExternalSource.to_external_config
                <gfw.common.bigquery.ExternalSource.to_external_config>`.

            replace:
                If True, the table will be deleted and recreated if it already exists.
                Defaults to False.

            **kwargs:
                Extra keyword arguments to be passed to the :meth:`client.create_table` method.

        Returns:
            The created table.
        """
        table_ref = self._create_table_reference(table)

        bq_table = bigquery.table.Table(table_ref, schema=schema)
        bq_table.labels = labels or {}
        bq_table.description = description

        if external_config is None:
            bq_table.require_partition_filter = require_partition_filter
        else:
            bq_table.external_data_configuration = external_config

        if partition_field is not None:
            bq_table.time_partitioning = bigquery.table.TimePartitioning(
                type_=partition_type, field=partition_field
            )

        if clustering_fields is not None:
            bq_table.clustering_fields = clustering_fields

        if replace:
            self.client.delete_table(table_ref, not_found_ok=True)

        return self.client.create_table(bq_table, **kwargs)

    def ensure_table(
        self,
        table_config: TableConfig,
        labels: Optional[dict[str, str]] = None,
    ) -> bigquery.table.Table:
        """Creates the table of a config if it is missing, and updates its external source.

        An existing external table is updated in place if its external source or its partition
        filter differs from the config, see :meth:`TableConfig.differences`. The table is never
        deleted or recreated. Any other difference, e.g. the description or the schema, and any
        difference of a native table, is only logged. For those, see :meth:`update_table_metadata`
        and ``allow_table_recreation`` in :meth:`run_query`.

        Args:
            table_config:
                The :class:`~gfw.common.bigquery.TableConfig` of the table.

            labels:
                Labels to set when the table is created. An existing table keeps its labels.

        Returns:
            The existing table, updated if it needed it, or the created one.

        Raises:
            TableUpdateError: If the table still differs after updating it.
        """
        table_id = table_config.table_id

        try:
            existing = self.client.get_table(table_id)
        except NotFound:
            logger.info(f"Creating table: {table_id}...")

            return self.create_table(
                **table_config.to_bigquery_params(), labels=labels, exists_ok=True
            )

        differences = table_config.differences(existing)
        updatable = _updatable_differences(table_config, differences)
        for key, difference in differences.items():
            if key not in updatable:
                logger.warning(f"Table {table_id}: {key} {difference}. Leaving it as it is.")

        if not updatable:
            logger.info(f"Table {table_id} has the expected external source.")

            return existing

        description = "; ".join(f"{key} {difference}" for key, difference in updatable.items())
        logger.warning(f"Table {table_id} differs ({description}). Updating it...")

        existing.external_data_configuration = table_config.external.to_external_config(
            require_partition_filter=table_config.require_partition_filter
        )
        self.client.update_table(existing, ["external_data_configuration"])

        updated = self.client.get_table(table_id)
        remaining = _updatable_differences(table_config, table_config.differences(updated))
        if remaining:
            raise TableUpdateError(
                f"{table_id} still differs after updating it: "
                + "; ".join(f"{key} {difference}" for key, difference in remaining.items())
            )

        return updated

    def create_external_table(
        self,
        table: str,
        source_uris: List[str],
        description: str = "",
        schema: Optional[List[bigquery.SchemaField]] = None,
        source_format: str = bigquery.ExternalSourceFormat.PARQUET,
        hive_partition_uri_prefix: Optional[str] = None,
        hive_partition_keys: Optional[Dict[str, str]] = None,
        require_partition_filter: bool = False,
        replace: bool = False,
        **kwargs: Any,
    ) -> bigquery.table.Table:
        """Creates a BigQuery external table.

        Args:
            table:
                Table name like ``project.dataset.table``.

            source_uris:
                List of GCS URIs, e.g. ``['gs://bucket/*.parquet']``.

            description:
                Text to include in the table's description field.

            schema:
                Schema of the table. If not provided, autodetect is enabled.

            source_format:
                The format of the source files. Defaults to PARQUET.

            hive_partition_uri_prefix:
                URI prefix for hive partitioning, e.g. ``'gs://bucket/'``.

            hive_partition_keys:
                Partition keys and their types, in the order of the path, e.g.
                ``{'event_date': 'DATE', 'event_hour': 'INT64'}``. If given, the hive partitioning
                mode is ``CUSTOM`` and BigQuery does not list the files to infer the keys, which
                times out when there are too many. If not given, the mode is ``AUTO``.
                Requires ``hive_partition_uri_prefix``.

            require_partition_filter:
                If True, queries must include a partition filter. Defaults to False.

            replace:
                If True, the table will be deleted and recreated if it already exists.
                Defaults to False.

            **kwargs:
                Extra keyword arguments passed to ``client.create_table``.

        Returns:
            The created table.
        """
        external_source = ExternalSource(
            source_uris=source_uris,
            source_format=source_format,
            hive_partition_uri_prefix=hive_partition_uri_prefix,
            hive_partition_keys=hive_partition_keys,
        )
        external_config = external_source.to_external_config(
            autodetect=schema is None,
            require_partition_filter=require_partition_filter,
        )

        return self.create_table(
            table,
            description=description,
            schema=schema,
            external_config=external_config,
            replace=replace,
            **kwargs,
        )

    def create_view(
        self,
        view_id: str,
        view_query: str,
        description: str = "",
        schema: Optional[List[Dict[str, Any]]] = None,
        labels: Optional[dict[str, str]] = None,
    ) -> None:
        """Creates or replaces a BigQuery view.

            This method is declarative: the provided query becomes the
            source of truth for the view definition. If the view already
            exists, it is replaced. If it does not exist, it is created.

        Args:
            view_id:
                The destination view, e.g. ``project.dataset.view_id``.

            view_query:
                The SELECT query that defines the view.

            description:
                Text to include in the view's description field. May be
                empty, resulting in an empty description.

            schema:
                Schema field dicts (as in a JSON schema file, each with at
                least ``name`` and an optional ``description``) used to carry
                column-level descriptions onto the view. Fields without a
                ``description`` get an empty one. Pass the same schema as the
                underlying table's when its columns and the view's output
                columns match, so descriptions aren't duplicated by hand.

                BigQuery's ``CREATE VIEW (col, ...) AS SELECT`` column-list
                syntax binds this list to the query's output columns *by
                position*. Since ``schema``'s order has no guaranteed
                relationship to ``view_query``'s actual output order (e.g. a
                JSON schema file maintained separately from the query), this
                method first dry-runs ``view_query`` -- a free, read-only
                metadata call -- to learn its real output order from BigQuery
                itself, and builds the column list in that order. The view
                itself is still created by a single, atomic DDL statement.

            labels:
                Dictionary of labels to audit costs, set on the view and on the
                DDL job that creates it.
        """
        column_list = ""
        if schema:
            descriptions = {f["name"]: f.get("description", "") for f in schema}
            output_fields = self._dry_run_output_field_names(view_query)
            fields = [
                f'{name} OPTIONS(description="""{descriptions.get(name, "")}""")'
                for name in output_fields
            ]
            column_list = f" ({', '.join(fields)})"

        labels = labels or {}
        options = [f'description="""{description}"""']
        if labels:
            label_pairs = ", ".join(f'("{k}", "{v}")' for k, v in labels.items())
            options.append(f"labels=[{label_pairs}]")

        options_clause = f" OPTIONS({', '.join(options)})"

        ddl = f"""
        CREATE OR REPLACE VIEW `{view_id}`{column_list}{options_clause} AS
        {view_query}
        """
        self.client.query(ddl, job_config=bigquery.QueryJobConfig(labels=labels)).result()

    def _dry_run_output_field_names(self, query: str) -> List[str]:
        """Returns the output column names of `query`, in order, via a dry run."""
        job_config = bigquery.QueryJobConfig(dry_run=True, use_query_cache=False)
        job = self.client.query(query, job_config=job_config)
        return [field.name for field in job.schema]

    def run_query(
        self,
        query_str: str,
        destination: Optional[str] = None,
        write_disposition: str = WriteDisposition.WRITE_APPEND,
        clustering_fields: Optional[list[str]] = None,
        session_id: Optional[str] = None,
        labels: Optional[dict[str, Any]] = None,
        partition_field: Optional[str] = None,
        partition_type: str = bigquery.table.TimePartitioningType.DAY,
        schema: Optional[List[Dict[str, str]]] = None,
        description: Optional[str] = None,
        allow_table_recreation: bool = False,
        update_table_metadata: bool = False,
        **kwargs: Any,
    ) -> QueryResult:
        """Runs a query.

        Args:
            query_str:
                The query to run.

            destination:
                The table in which to write the outputs of the query.

            write_disposition:
                The write disposition.

            clustering_fields:
                List of field names to use for clustering.

            session_id:
                The session_id to use for the query.

            labels:
                Labels to apply to the query job and, with ``update_table_metadata``, to the
                destination table (replacing its existing labels) once the query finishes.

            partition_field:
                Name of the field to partition the destination table by. Only used when the
                query creates the table; for an existing table, BigQuery fails the job if it
                doesn't match the table's own partitioning.

            partition_type:
                The type of partitioning to use (e.g., ``DAY``, ``MONTH``). Defaults to ``DAY``.

            schema:
                Schema to set on the destination table once the query finishes (needs
                ``update_table_metadata``). Always pass it
                with ``WRITE_TRUNCATE``, which replaces the table's schema with the query's,
                dropping column descriptions (a warning is logged otherwise). Fields can't be
                reordered or have their type or mode tightened this way.

            description:
                Description to set on the destination table once the query finishes (needs
                ``update_table_metadata``).

            update_table_metadata:
                Whether to set ``schema``, ``description`` and ``labels`` on the destination
                table once the query finishes. It is off by default, because the update reads
                the table and patches it: it adds a call, and it can fail when another job
                writes the table in between. When running ``run_query`` in a loop over the same
                table, leave it off and call ``update_table_metadata`` once after the loop.

            allow_table_recreation:
                Allows dropping and recreating the destination table to change its partitioning
                or clustering, which BigQuery can't change on an existing table (the job fails,
                with ``WRITE_TRUNCATE`` too). It's a permission, not a request: the table is only
                recreated when all of these hold:

                1. ``write_disposition`` is ``WRITE_TRUNCATE``;
                2. ``destination`` is a whole table, not a partition (``table$20240101``);
                3. the table exists and its partitioning or clustering differ from the given
                   ``partition_field``, ``partition_type`` and ``clustering_fields``, taken
                   together as the requested layout. If none of them is given, the table keeps
                   its layout and nothing is compared.

                Otherwise the query runs as usual (a warning is logged if there is a destination
                but conditions 1 or 2 don't hold). When recreating, the query is written to
                ``<destination>_staging`` first, so the table is untouched if it fails; then the
                table is dropped, the staging table is copied into it, and the staging table is
                deleted. The table is missing only during the copy. Its IAM policy is copied
                over; if it has row-level access policies or column policy tags,
                :class:`TableRecreationError` is raised instead, as they would be lost. In
                dry-run mode, nothing is dropped or copied.

            **kwargs:
                Extra keyword arguments to be passed to :class:`job.QueryJobConfig` constructor.

        Returns:
            An instance wrapping the BigQuery QueryJob, providing convenient access
            to the query results and metadata.
        """
        if (
            allow_table_recreation
            and destination is not None
            and self._table_layout_differs(
                destination, write_disposition, partition_field, partition_type, clustering_fields
            )
        ):
            return self._run_query_recreating_table(
                query_str,
                destination=destination,
                clustering_fields=clustering_fields,
                session_id=session_id,
                labels=labels,
                partition_field=partition_field,
                partition_type=partition_type,
                schema=schema,
                description=description,
                **kwargs,
            )

        connection_properties = []

        if session_id is not None:
            connection_properties.append(
                bigquery.query.ConnectionProperty(key="session_id", value=session_id)
            )

        job_config = bigquery.job.QueryJobConfig(
            connection_properties=connection_properties,
            labels=labels or {},
            priority=bigquery.enums.QueryPriority.INTERACTIVE,
            **kwargs,
        )

        if destination is not None:
            if clustering_fields is not None:
                job_config.clustering_fields = list(clustering_fields)

            if partition_field is not None:
                job_config.time_partitioning = bigquery.table.TimePartitioning(
                    type_=partition_type, field=partition_field
                )
            job_config.destination = self._create_table_reference(destination)
            job_config.priority = bigquery.enums.QueryPriority.BATCH
            job_config.write_disposition = write_disposition

        logger.debug("Query to execute:")
        logger.debug(query_str)

        query_job = self.client.query(query_str, job_config=job_config)
        logger.debug(f"BigQuery QueryJob id: {query_job.job_id}.")

        # Block until the job completes so errors surface immediately rather than lazily.
        row_iterator = query_job.result()

        if destination is not None:
            # A dry run doesn't write the destination, which may not exist yet.
            if update_table_metadata and not self._dry_run:
                self.update_table_metadata(
                    destination, schema=schema, description=description, labels=labels
                )

            if write_disposition == WriteDisposition.WRITE_TRUNCATE and not (
                update_table_metadata and schema is not None
            ):
                logger.warning(
                    f"WRITE_TRUNCATE into {destination} without a schema: BigQuery replaces the "
                    "table's schema with the query's, so its column descriptions are lost. "
                    "Pass schema= and update_table_metadata=True to keep them."
                )

        return QueryResult(query_job, row_iterator)

    def _table_layout_differs(
        self,
        destination: str,
        write_disposition: str,
        partition_field: Optional[str],
        partition_type: str,
        clustering_fields: Optional[list[str]],
    ) -> bool:
        """Whether the destination must be recreated to get the requested layout."""
        if write_disposition != WriteDisposition.WRITE_TRUNCATE or "$" in destination:
            logger.warning(
                "allow_table_recreation only applies to WRITE_TRUNCATE into a whole table. "
                "Ignoring it."
            )
            return False

        if partition_field is None and clustering_fields is None:
            return False

        try:
            table = self.client.get_table(self._create_table_reference(destination))
        except NotFound:
            return False

        actual_partitioning = None
        if table.time_partitioning is not None:
            actual_partitioning = (table.time_partitioning.type_, table.time_partitioning.field)

        requested_partitioning = None
        if partition_field is not None:
            requested_partitioning = (partition_type, partition_field)

        actual_clustering = list(table.clustering_fields or [])
        requested_clustering = list(clustering_fields or [])

        return (
            actual_partitioning != requested_partitioning
            or actual_clustering != requested_clustering
        )

    def _run_query_recreating_table(
        self,
        query_str: str,
        destination: str,
        schema: Optional[List[Dict[str, str]]] = None,
        description: Optional[str] = None,
        labels: Optional[dict[str, Any]] = None,
        **kwargs: Any,
    ) -> QueryResult:
        """Runs the query into a staging table and replaces ``destination`` with a copy of it."""
        if self._dry_run:
            logger.warning(
                f"{destination} would be recreated with a new partitioning or clustering."
            )
            # Without a destination, the layout arguments in kwargs are ignored.
            return self.run_query(query_str, labels=labels, **kwargs)

        table_ref = self._create_table_reference(destination)
        staging = f"{destination}_staging"
        staging_ref = self._create_table_reference(staging)

        self._check_table_can_be_recreated(self.client.get_table(table_ref))
        iam_policy = self.client.get_iam_policy(table_ref)

        logger.warning(
            f"The partitioning or clustering of {destination} differs from the requested one. "
            f"Recreating it through {staging}..."
        )
        self.client.delete_table(staging_ref, not_found_ok=True)
        result = self.run_query(
            query_str,
            destination=staging,
            write_disposition=WriteDisposition.WRITE_TRUNCATE,
            schema=schema,
            description=description,
            labels=labels,
            **kwargs,
        )

        self.client.delete_table(table_ref)
        self.client.copy_table(staging_ref, table_ref).result()
        self.client.delete_table(staging_ref)

        if iam_policy.bindings:
            new_policy = self.client.get_iam_policy(table_ref)
            new_policy.bindings = iam_policy.bindings
            self.client.set_iam_policy(table_ref, new_policy)

        self.update_table_metadata(
            destination, schema=schema, description=description, labels=labels
        )

        return result

    def _check_table_can_be_recreated(self, table: bigquery.table.Table) -> None:
        """Raises if dropping the table would lose policies that can't be copied over."""
        if _has_policy_tags(table.schema):
            raise TableRecreationError(
                f"{table.full_table_id} has column policy tags, which recreating it would lose."
            )

        if self._list_row_access_policies(table):
            raise TableRecreationError(
                f"{table.full_table_id} has row-level access policies, "
                "which recreating it would lose."
            )

    def _list_row_access_policies(self, table: bigquery.table.Table) -> List[Dict[str, Any]]:
        # The client library has no method for this, so call the REST API.
        path = (
            f"/projects/{table.project}/datasets/{table.dataset_id}"
            f"/tables/{table.table_id}/rowAccessPolicies"
        )
        response = self.client._connection.api_request(  # type: ignore[no-untyped-call]
            method="GET", path=path
        )
        return response.get("rowAccessPolicies", [])

    def update_table_metadata(
        self,
        table: str,
        schema: Optional[List[Dict[str, str]]] = None,
        description: Optional[str] = None,
        labels: Optional[dict[str, str]] = None,
        require_partition_filter: Optional[bool] = None,
    ) -> bigquery.table.Table:
        """Updates an existing table's schema, description, labels and/or partition filter.

        Only the arguments that are given are updated. If the table changes while it is being
        updated (e.g. another job writes it), the table is read again and the update retried.

        Args:
            table:
                Table name like ``dataset.table``.

            schema:
                Schema to set. Can add fields, relax modes and change descriptions, but BigQuery
                doesn't allow reordering fields, changing their type or tightening their mode.

            description:
                Description to set.

            labels:
                Labels to set, replacing the table's existing ones. Empty labels leave the
                table's labels alone.

            require_partition_filter:
                Whether queries over the table must filter on the partition field.
                ``None`` leaves the table's setting alone.

        Returns:
            The updated table.
        """

        def update() -> bigquery.table.Table:
            bq_table = self.client.get_table(self._create_table_reference(table))

            fields = []
            if schema is not None:
                bq_table.schema = schema
                fields.append("schema")

            if description is not None:
                bq_table.description = description
                fields.append("description")

            if labels:
                bq_table.labels = labels
                fields.append("labels")

            if require_partition_filter is not None:
                bq_table.require_partition_filter = require_partition_filter
                fields.append("require_partition_filter")

            return self.client.update_table(bq_table, fields)

        try:
            return _RETRY_ON_PRECONDITION_FAILED(update)()
        except RetryError as e:
            raise e.cause from e

    def load_from_json(
        self,
        rows: list[dict[str, Any]],
        destination: str,
        partition_field: Optional[str] = None,
        partition_type: str = bigquery.table.TimePartitioningType.DAY,
        **kwargs: Any,
    ) -> None:
        """Loads an iterable of json rows into BigQuery table.

        Args:
            rows:
                The iterable of JSON dictionaries containing data to be loaded.

            destination:
                The table in which to write the data.

            partition_field:
                The field to use for partitioning the BigQuery table (optional).

            partition_type:
                The type of partitioning to use (e.g., ``DAY``, ``HOUR``).
                Defaults to ``DAY``.

            **kwargs:
                Extra keyword arguments to be passed to the :class:`job.LoadJobConfig` constructor.
        """
        job_config = bigquery.job.LoadJobConfig(**kwargs)

        if partition_field is not None:
            job_config.time_partitioning = bigquery.table.TimePartitioning(
                type_=partition_type, field=partition_field
            )

        self.client.load_table_from_json(
            json_rows=rows, destination=destination, job_config=job_config
        )

    def fetch_schema(self, table: str) -> Schema:
        """Fetch the schema of a BigQuery table.

        Args:
            table:
                Fully-qualified table name (``project.dataset.table``).

        Returns:
            A :class:`Schema` wrapping the table's schema fields.
        """
        bq_table = self.client.get_table(table)
        return Schema(list(bq_table.schema))

    def _create_table_reference(self, table_name: str) -> bigquery.table.TableReference:
        return bigquery.table.TableReference.from_string(
            table_name, default_project=self.client.project
        )

    @staticmethod
    def format_jinja2(
        template_path: Path, search_path: Union[list[Path], Path] = Path("./"), **kwargs: Any
    ) -> str:
        """Render a Jinja2 template with the given keyword arguments.

        Args:
            template_path:
                The path to the Jinja2 template.

            search_path:
                The base directory in which to search for the template path.
                Can be a list of paths.

            **kwargs:
                Parameters required to render the query.
                It may contain extra parameters which are not used by the template,
                but all required parameters must be provided.

        Returns:
            The rendered query.
        """
        jinja2_env = Environment(loader=FileSystemLoader(search_path), undefined=StrictUndefined)
        sql_template = jinja2_env.get_template(str(template_path))
        query = sql_template.render(kwargs)

        return query


def _has_policy_tags(fields: List[Any]) -> bool:
    for field in fields:
        # Fields can be dicts, like the schemas given to run_query (e.g. on a mocked table).
        if isinstance(field, dict):
            field = bigquery.SchemaField.from_api_repr(field)

        if field.policy_tags is not None and field.policy_tags.names:
            return True
        if _has_policy_tags(list(field.fields)):
            return True
    return False


def _updatable_differences(
    table_config: TableConfig, differences: dict[str, Difference]
) -> dict[str, Difference]:
    """Returns the differences that updating the external configuration of a table fixes."""
    if table_config.external is None:
        return {}

    return {
        key: difference
        for key, difference in differences.items()
        if key.startswith("external.") or key == "require_partition_filter"
    }
