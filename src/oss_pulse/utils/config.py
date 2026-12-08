"""Environment-aware naming for catalogs, schemas, tables and volume paths.

Environments are isolated by schema prefix inside one catalog (AGENTS.md §3):
`dev_bronze`, `prod_bronze`, ... Nothing else in the code base builds these names.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from typing import Literal

Env = Literal["dev", "prod"]
Layer = Literal["landing", "bronze", "staging", "intermediate", "marts"]

ENVS: tuple[Env, ...] = ("dev", "prod")
LAYERS: tuple[Layer, ...] = ("landing", "bronze", "staging", "intermediate", "marts")


@dataclass(frozen=True)
class Settings:
    env: Env
    catalog: str

    def __post_init__(self) -> None:
        if self.env not in ENVS:
            raise ValueError(f"env must be one of {ENVS}, got {self.env!r}")
        if not self.catalog:
            raise ValueError("catalog must not be empty")

    def schema(self, layer: Layer) -> str:
        if layer not in LAYERS:
            raise ValueError(f"layer must be one of {LAYERS}, got {layer!r}")
        return f"{self.env}_{layer}"

    @property
    def landing_volume_path(self) -> str:
        """Where raw hourly GH Archive files are downloaded."""
        return f"/Volumes/{self.catalog}/{self.schema('landing')}/gharchive"

    @property
    def checkpoint_volume_path(self) -> str:
        """Auto Loader checkpoints and inferred-schema location for bronze."""
        return f"/Volumes/{self.catalog}/{self.schema('bronze')}/checkpoints"

    @property
    def bronze_events_table(self) -> str:
        return f"{self.catalog}.{self.schema('bronze')}.gh_events"


def add_settings_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--env", required=True, choices=ENVS)
    parser.add_argument("--catalog", required=True)


def settings_from_args(args: argparse.Namespace) -> Settings:
    return Settings(env=args.env, catalog=args.catalog)
