import pytest

from google.api_core.exceptions import NotFound
from google.cloud import bigquery

from gfw.common.bigquery import BigQueryHelper, ExternalSource, TableConfig


PREFIX = "gs://bucket/messages/"
URIS = ["gs://bucket/messages/*.parquet"]
KEYS = {"event_date": "DATE"}
TABLE_ID = "project.dataset.table"


class DummyTableConfig(TableConfig):
    @property
    def schema(self):
        return [{"name": "id", "type": "INT64"}]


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


@pytest.fixture
def helper():
    return BigQueryHelper.mocked(project="test")


def test_ensure_table_creates_a_missing_table(helper):
    helper.client.get_table.side_effect = NotFound("not found")

    helper.ensure_table(external_config(), labels={"a": "b"})

    table = helper.client.create_table.call_args.args[0]
    assert table.labels == {"a": "b"}
    assert table.external_data_configuration.source_uris == URIS
    helper.client.update_table.assert_not_called()


def test_ensure_table_updates_the_external_source_of_an_existing_table(helper):
    helper.client.get_table.return_value = bigquery.Table(TABLE_ID)

    helper.ensure_table(external_config(require_partition_filter=True))

    table, fields = helper.client.update_table.call_args.args
    assert fields == ["external_data_configuration"]
    external = table.external_data_configuration
    assert external.source_uris == URIS
    assert external.hive_partitioning.mode == "CUSTOM"
    assert external.hive_partitioning.require_partition_filter is True
    helper.client.create_table.assert_not_called()
    helper.client.delete_table.assert_not_called()


def test_ensure_table_removes_the_hive_partitioning_of_an_existing_table(helper):
    helper.client.get_table.return_value = bigquery.Table(TABLE_ID)
    config = external_config(external=ExternalSource(source_uris=URIS))

    helper.ensure_table(config)

    table, _ = helper.client.update_table.call_args.args
    assert table.external_data_configuration.to_api_repr()["hivePartitioningOptions"] is None


def test_ensure_table_never_changes_an_existing_native_table(helper):
    existing = bigquery.Table(TABLE_ID)
    helper.client.get_table.return_value = existing
    config = DummyTableConfig(table_id=TABLE_ID, schema_file="schema.json")

    assert helper.ensure_table(config) is existing

    helper.client.create_table.assert_not_called()
    helper.client.update_table.assert_not_called()
    helper.client.delete_table.assert_not_called()
