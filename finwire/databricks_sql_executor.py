from __future__ import annotations

import time

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import ExecuteStatementRequestOnWaitTimeout, StatementState


class DatabricksSqlExecutor:
    """Executes SQL on Databricks."""

    def __init__(self, client: WorkspaceClient, warehouse_id: str, catalog: str, schema: str) -> None:
        self.client = client
        self.warehouse_id = warehouse_id
        self.catalog = catalog
        self.schema = schema

    def execute(
        self,
        statement: str,
        *,
        use_context: bool = True,
        catalog: str | None = None,
        schema: str | None = None,
    ) -> list[list[str]]:
        catalog_name = (catalog if catalog is not None else self.catalog) if use_context else None
        schema_name = (schema if schema is not None else self.schema) if use_context else None

        response = self.client.statement_execution.execute_statement(
            statement=statement,
            warehouse_id=self.warehouse_id,
            catalog=catalog_name,
            schema=schema_name,
            wait_timeout="30s",
            on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CONTINUE,
        )

        while (
            response.status is not None
            and response.status.state in {StatementState.PENDING, StatementState.RUNNING}
        ):
            if not response.statement_id:
                raise RuntimeError("Databricks did not return statement_id for running statement.")
            time.sleep(1.0)
            response = self.client.statement_execution.get_statement(response.statement_id)

        state = response.status.state if response.status else None
        if state != StatementState.SUCCEEDED:
            error_message = "unknown Databricks SQL error"
            if response.status and response.status.error and response.status.error.message:
                error_message = response.status.error.message
            raise RuntimeError(f"Databricks SQL failed ({state}): {error_message}")

        return response.result.data_array if response.result and response.result.data_array else []
