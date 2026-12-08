import argparse

import pytest

from oss_pulse.utils.config import Settings, add_settings_args, settings_from_args


def test_schema_is_prefixed_by_env() -> None:
    assert Settings("dev", "workspace").schema("bronze") == "dev_bronze"
    assert Settings("prod", "workspace").schema("marts") == "prod_marts"


def test_derived_locations() -> None:
    s = Settings("dev", "workspace")
    assert s.landing_volume_path == "/Volumes/workspace/dev_landing/gharchive"
    assert s.checkpoint_volume_path == "/Volumes/workspace/dev_bronze/checkpoints"
    assert s.bronze_events_table == "workspace.dev_bronze.gh_events"


@pytest.mark.parametrize("env", ["test", "PROD", ""])
def test_unknown_env_is_rejected(env: str) -> None:
    with pytest.raises(ValueError, match="env must be one of"):
        Settings(env, "workspace")  # type: ignore[arg-type]


def test_empty_catalog_is_rejected() -> None:
    with pytest.raises(ValueError, match="catalog"):
        Settings("dev", "")


def test_unknown_layer_is_rejected() -> None:
    with pytest.raises(ValueError, match="layer must be one of"):
        Settings("dev", "workspace").schema("gold")  # type: ignore[arg-type]


def test_settings_from_cli_args() -> None:
    parser = argparse.ArgumentParser()
    add_settings_args(parser)
    args = parser.parse_args(["--env", "prod", "--catalog", "workspace"])
    assert settings_from_args(args) == Settings("prod", "workspace")


def test_cli_rejects_unknown_env() -> None:
    parser = argparse.ArgumentParser()
    add_settings_args(parser)
    with pytest.raises(SystemExit):
        parser.parse_args(["--env", "staging", "--catalog", "workspace"])
