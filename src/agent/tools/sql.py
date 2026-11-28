"""Read-only SQL access for the ops agent's tools (P6.6).

Every tool query goes through ``Sql.query``, which
- accepts only SELECT / WITH / DESCRIBE statements (the agent can never change data),
- returns at most ``max_rows`` rows as dicts, with long text cut to ``max_chars``.
Table names coming from the LLM are checked against allow-lists before they reach SQL.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass

READ_ONLY = re.compile(r"^\s*(SELECT|WITH|DESCRIBE)\b", re.IGNORECASE)
TABLE_NAME = re.compile(r"^(bronze|silver|gold|ml|ops)\.[a-z0-9_]+$")


class ToolError(ValueError):
    """A tool was called with an argument it can't accept; the message tells the LLM why."""


def check_table(table: str, allowed: set[str] | None = None) -> str:
    table = table.strip().lower()
    if allowed is not None and table not in allowed:
        raise ToolError(f"unknown table {table!r}; allowed: {', '.join(sorted(allowed))}")
    if not TABLE_NAME.match(table):
        raise ToolError(f"table must look like schema.table (e.g. silver.smard_prices): {table!r}")
    return table


def cut(value, max_chars: int):
    if isinstance(value, str) and len(value) > max_chars:
        return value[:max_chars] + " ...[cut]"
    return value


@dataclass
class Sql:
    """Runs read-only statements in one catalog. ``execute`` takes a SQL string and returns
    ([(column name, type)], rows); in Databricks it is the SQL warehouse (see
    ``from_workspace``), in tests a fake."""

    catalog: str
    execute: Callable[[str], tuple[list[tuple[str, str]], list[list]]]
    max_rows: int = 50
    max_chars: int = 2000

    def query(self, sql: str, max_rows: int | None = None) -> list[dict]:
        if not READ_ONLY.match(sql):
            raise ToolError("tools may only read: SELECT, WITH or DESCRIBE")
        limit = min(max_rows or self.max_rows, self.max_rows)
        columns, rows = self.execute(sql)
        names = [c for c, _ in columns]
        return [
            {c: cut(v, self.max_chars) for c, v in zip(names, row, strict=False)}
            for row in rows[:limit]
        ]

    def schema(self, select_sql: str) -> dict[str, str]:
        """Column name -> type of a SELECT, without reading rows (LIMIT 0)."""
        if not READ_ONLY.match(select_sql):
            raise ToolError("tools may only read: SELECT, WITH or DESCRIBE")
        columns, _ = self.execute(f"{select_sql} LIMIT 0")
        return {c: t for c, t in columns}

    def t(self, table: str) -> str:
        """Fully qualified name of an already checked table."""
        return f"{self.catalog}.{table}"

    @classmethod
    def from_workspace(cls, w, catalog: str, warehouse_id: str, **kw) -> Sql:
        from databricks.sdk.service.sql import StatementState

        def execute(sql: str):
            r = w.statement_execution.execute_statement(
                statement=sql, warehouse_id=warehouse_id, wait_timeout="50s"
            )
            if r.status.state != StatementState.SUCCEEDED:
                err = r.status.error.message if r.status.error else r.status.state
                raise ToolError(f"query failed: {err}")
            cols = [(c.name, c.type_text) for c in r.manifest.schema.columns] if r.manifest else []
            return cols, (r.result.data_array if r.result and r.result.data_array else [])

        return cls(catalog=catalog, execute=execute, **kw)
