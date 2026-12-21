import pytest

from gfw.common.bigquery.external_source import ExternalSource, hive_key_names


URIS = ["gs://bucket/messages/*.parquet"]


def test_to_external_config_without_hive_options():
    config = ExternalSource(source_uris=URIS).to_external_config()

    assert config.source_uris == URIS
    assert config.source_format == "PARQUET"
    assert config.autodetect is False
    assert config.hive_partitioning is None


def test_to_external_config_autodetect():
    config = ExternalSource(source_uris=URIS).to_external_config(autodetect=True)

    assert config.autodetect is True


def test_to_external_config_uses_auto_hive_mode_by_default():
    source = ExternalSource(source_uris=URIS, hive_partition_uri_prefix="gs://bucket/messages/")

    hive = source.to_external_config().hive_partitioning

    assert hive.mode == "AUTO"
    assert hive.source_uri_prefix == "gs://bucket/messages/"


@pytest.mark.parametrize("prefix", ["gs://bucket/messages/", "gs://bucket/messages"])
def test_to_external_config_with_partition_keys_uses_custom_hive_mode(prefix):
    source = ExternalSource(
        source_uris=URIS,
        hive_partition_uri_prefix=prefix,
        hive_partition_keys=[
            {"name": "event_source", "type": "STRING"},
            {"name": "event_date", "type": "DATE"},
        ],
    )

    hive = source.to_external_config(require_partition_filter=True).hive_partitioning

    assert hive.mode == "CUSTOM"
    assert hive.source_uri_prefix == "gs://bucket/messages/{event_source:STRING}/{event_date:DATE}"
    assert hive.require_partition_filter is True


def test_to_external_config_partition_keys_require_prefix():
    source = ExternalSource(
        source_uris=URIS, hive_partition_keys=[{"name": "event_date", "type": "DATE"}]
    )

    with pytest.raises(ValueError, match="hive_partition_uri_prefix"):
        source.to_external_config()


def hive_source(**kwargs):
    return ExternalSource(
        source_uris=URIS,
        hive_partition_uri_prefix="gs://bucket/messages/",
        **kwargs,
    )


def test_to_external_config_sends_null_hive_options_if_not_hive_partitioned():
    config = ExternalSource(source_uris=URIS).to_external_config()

    assert config.to_api_repr()["hivePartitioningOptions"] is None


def test_hive_key_names_of_a_custom_prefix():
    config = ExternalSource(
        source_uris=URIS,
        hive_partition_uri_prefix="gs://bucket/messages/",
        hive_partition_keys=[
            {"name": "event_source", "type": "STRING"},
            {"name": "event_date", "type": "DATE"},
        ],
    ).to_external_config()

    assert hive_key_names(config) == ["event_source", "event_date"]


def test_hive_key_names_is_empty_in_auto_mode_and_without_hive_options():
    auto = ExternalSource(
        source_uris=URIS, hive_partition_uri_prefix="gs://bucket/messages/"
    ).to_external_config()
    plain = ExternalSource(source_uris=URIS).to_external_config()

    assert hive_key_names(auto) == []
    assert hive_key_names(plain) == []
