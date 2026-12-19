import pytest

from google.api_core.exceptions import NotFound
from google.cloud import bigquery

from gfw.common.bigquery import (
    BigQueryHelper,
    Difference,
    ExternalSource,
    TableConfig,
    TableUpdateError,
)
from gfw.common.bigquery.table_description import TableDescription


PREFIX = "gs://bucket/messages/"
URIS = ["gs://bucket/messages/*.parquet"]
KEYS = {"event_date": "DATE"}
TABLE_ID = "project.dataset.table"


class DummyTableConfig(TableConfig):
    @property
    def schema(self):
        return [{"name": "id", "type": "INT64"}, {"name": "name", "type": "STRING"}]


def external_config(**changes):
    kwargs = {
        "table_id": TABLE_ID,
        "schema_file": "schema.json",
        "external": ExternalSource(
            source_uris=URIS, hive_partition_uri_prefix=PREFIX, hive_partition_keys=KEYS
        ),
    }
    kwargs.update(changes)

    return DummyTableConfig(**kwargs)


def native_config(**changes):
    kwargs = {
        "table_id": TABLE_ID,
        "schema_file": "schema.json",
        "partition_field": "timestamp",
        "partition_type": "DAY",
        "clustering_fields": ("id",),
    }
    kwargs.update(changes)

    return DummyTableConfig(**kwargs)


def existing_external(config, **changes):
    """The table BigQuery returns for an external config, with changes to its configuration."""
    table = bigquery.Table(
        TABLE_ID,
        schema=[
            bigquery.SchemaField("id", "INTEGER"),
            bigquery.SchemaField("name", "STRING"),
        ],
    )
    external = config.external.to_external_config(
        require_partition_filter=config.require_partition_filter
    )
    for name, value in changes.items():
        setattr(external, name, value)

    table.external_data_configuration = external

    return table


def existing_native(**changes):
    table = bigquery.Table(
        TABLE_ID,
        schema=[
            bigquery.SchemaField("id", "INTEGER"),
            bigquery.SchemaField("name", "STRING"),
        ],
    )
    table.time_partitioning = bigquery.TimePartitioning(type_="DAY", field="timestamp")
    table.clustering_fields = ["id"]
    for name, value in changes.items():
        setattr(table, name, value)

    return table


@pytest.fixture
def helper():
    return BigQueryHelper.mocked(project="test")


# differences


def test_differences_is_empty_for_a_table_that_matches_an_external_config():
    config = external_config()

    assert config.differences(existing_external(config)) == {}


def test_differences_is_empty_for_a_table_that_matches_a_native_config():
    assert native_config().differences(existing_native()) == {}


def test_differences_does_not_confuse_the_legacy_names_of_the_types():
    config = external_config()
    table = existing_external(config)

    assert "schema.id" not in config.differences(table)


def test_differences_reports_a_field_type_change():
    config = external_config()
    table = existing_external(config)
    table.schema = [bigquery.SchemaField("id", "STRING"), bigquery.SchemaField("name", "STRING")]

    assert config.differences(table) == {"schema.id": Difference("STRING", "INTEGER")}


def test_differences_ignores_fields_only_one_side_has():
    config = external_config()
    table = existing_external(config)
    table.schema = [bigquery.SchemaField("event_date", "DATE")]

    assert config.differences(table) == {}


def test_differences_reports_the_description_only_if_the_config_has_one():
    config = external_config()
    table = existing_external(config)
    table.description = "A description."

    assert config.differences(table) == {}

    config.description = TableDescription(version="1", repo_name="r", relevant_params={})

    assert "description" in config.differences(table)


def test_differences_reports_a_native_table_for_an_external_config():
    config = external_config()

    differences = config.differences(existing_native())

    assert differences["external"] == Difference(None, config.external)


def test_differences_reports_the_external_source():
    config = external_config()
    table = existing_external(config, source_uris=["gs://bucket/other/*.parquet"])

    assert set(config.differences(table)) == {"external.source_uris"}


def test_differences_reports_the_partition_filter_of_an_external_table():
    config = external_config(require_partition_filter=True)
    table = existing_external(external_config(require_partition_filter=False))

    assert config.differences(table) == {"require_partition_filter": Difference(False, True)}


def test_differences_reports_partitioning_and_clustering_of_a_native_table():
    table = existing_native(clustering_fields=["name"])
    table.time_partitioning = bigquery.TimePartitioning(type_="HOUR", field="timestamp")

    assert native_config().differences(table) == {
        "partitioning": Difference(("HOUR", "timestamp"), ("DAY", "timestamp")),
        "clustering_fields": Difference(["name"], ["id"]),
    }


# ensure_table


def test_ensure_table_creates_a_missing_table(helper):
    helper.client.get_table.side_effect = NotFound("not found")

    helper.ensure_table(external_config(), labels={"a": "b"})

    table = helper.client.create_table.call_args.args[0]
    assert table.labels == {"a": "b"}
    assert table.external_data_configuration.source_uris == URIS
    helper.client.update_table.assert_not_called()


def test_ensure_table_keeps_a_table_that_matches(helper):
    config = external_config()
    existing = existing_external(config)
    helper.client.get_table.return_value = existing

    assert helper.ensure_table(config) is existing

    helper.client.create_table.assert_not_called()
    helper.client.update_table.assert_not_called()


def test_ensure_table_updates_the_external_source_in_place(helper):
    config = external_config()
    stale = existing_external(config, source_uris=["gs://bucket/other/*.parquet"])
    helper.client.get_table.side_effect = [stale, existing_external(config)]

    helper.ensure_table(config)

    updated, fields = helper.client.update_table.call_args.args
    assert fields == ["external_data_configuration"]
    assert updated.external_data_configuration.source_uris == URIS
    helper.client.create_table.assert_not_called()
    helper.client.delete_table.assert_not_called()


def test_ensure_table_updates_the_partition_filter_in_place(helper):
    config = external_config(require_partition_filter=True)
    stale = existing_external(external_config(require_partition_filter=False))
    helper.client.get_table.side_effect = [stale, existing_external(config)]

    helper.ensure_table(config)

    updated, _ = helper.client.update_table.call_args.args
    assert updated.external_data_configuration.hive_partitioning.require_partition_filter is True


def test_ensure_table_removes_the_hive_partitioning_with_null(helper):
    config = external_config(external=ExternalSource(source_uris=URIS))
    stale = existing_external(external_config())
    helper.client.get_table.side_effect = [stale, existing_external(config)]

    helper.ensure_table(config)

    updated, _ = helper.client.update_table.call_args.args
    assert updated.external_data_configuration.to_api_repr()["hivePartitioningOptions"] is None


def test_ensure_table_raises_if_the_table_still_differs_after_updating(helper):
    config = external_config()
    other = ["gs://bucket/other/*.parquet"]
    helper.client.get_table.side_effect = [
        existing_external(config, source_uris=other),
        existing_external(config, source_uris=other),
    ]

    with pytest.raises(TableUpdateError, match=r"external\.source_uris"):
        helper.ensure_table(config)


def test_ensure_table_leaves_other_differences_alone(helper, caplog):
    config = external_config()
    existing = existing_external(config)
    existing.schema = [
        bigquery.SchemaField("id", "STRING"),
        bigquery.SchemaField("name", "STRING"),
    ]
    helper.client.get_table.return_value = existing

    assert helper.ensure_table(config) is existing

    helper.client.update_table.assert_not_called()
    assert "schema.id" in caplog.text


def test_ensure_table_never_changes_an_existing_native_table(helper):
    existing = existing_native(clustering_fields=["name"])
    helper.client.get_table.return_value = existing

    assert helper.ensure_table(native_config()) is existing

    helper.client.create_table.assert_not_called()
    helper.client.update_table.assert_not_called()
    helper.client.delete_table.assert_not_called()
