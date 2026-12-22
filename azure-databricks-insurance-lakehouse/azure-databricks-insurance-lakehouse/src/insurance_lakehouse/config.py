"""Runtime configuration from environment variables.

No secrets live in code or in this repo. On Azure, values such as storage
account names come from job parameters / environment variables, and any
actual secret would come from Azure Key Vault via a Databricks secret scope.
See ``config/config.example.yaml`` and ``config/.env.example``.
"""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class LakehouseConfig:
    """Where each medallion layer lives (Unity Catalog names by default)."""

    catalog: str = "insurance_dev"
    bronze_schema: str = "bronze"
    silver_schema: str = "silver"
    gold_schema: str = "gold"
    quarantine_schema: str = "quarantine"
    # Landing zone for raw files, e.g. abfss://landing@<account>.dfs.core.windows.net/
    landing_path: str = "/Volumes/insurance_dev/bronze/landing"
    environment: str = "dev"

    def table(self, layer: str, name: str) -> str:
        """Fully-qualified Unity Catalog table name, e.g. insurance_dev.silver.policies."""
        schema = {
            "bronze": self.bronze_schema,
            "silver": self.silver_schema,
            "gold": self.gold_schema,
            "quarantine": self.quarantine_schema,
        }[layer]
        return f"{self.catalog}.{schema}.{name}"

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> LakehouseConfig:
        """Build config from LAKEHOUSE_* env vars, falling back to dev defaults."""
        env = os.environ if env is None else env
        return cls(
            catalog=env.get("LAKEHOUSE_CATALOG", cls.catalog),
            bronze_schema=env.get("LAKEHOUSE_BRONZE_SCHEMA", cls.bronze_schema),
            silver_schema=env.get("LAKEHOUSE_SILVER_SCHEMA", cls.silver_schema),
            gold_schema=env.get("LAKEHOUSE_GOLD_SCHEMA", cls.gold_schema),
            quarantine_schema=env.get("LAKEHOUSE_QUARANTINE_SCHEMA", cls.quarantine_schema),
            landing_path=env.get("LAKEHOUSE_LANDING_PATH", cls.landing_path),
            environment=env.get("LAKEHOUSE_ENV", cls.environment),
        )
