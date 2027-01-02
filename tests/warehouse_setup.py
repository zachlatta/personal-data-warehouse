"""The one test helper that builds a warehouse with every table in it."""

from __future__ import annotations

from personal_data_warehouse.postgres import PostgresWarehouse
from personal_data_warehouse.schema_upgrade import provision_everything
from tests.local_test_runtime import provisions_template


@provisions_template
def provision_every_table(wh: PostgresWarehouse) -> None:
    """A test that calls this starts from a clone of one shared template."""
    provision_everything(wh)
