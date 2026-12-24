import asyncio

from cao_octopus.db import Database


class SchemaCursor:
    def __init__(self, connection):
        self.connection = connection
        self.row = None

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return None

    async def execute(self, query, _params=None):
        normalized = " ".join(query.lower().split())
        self.connection.queries.append(normalized)
        if normalized == "show columns from worktrees like 'path_hash'":
            self.row = self.connection.path_hash_column
        elif normalized == "show columns from worktrees like 'state'":
            self.row = self.connection.state_column
        else:
            self.row = None

    async def fetchone(self):
        return self.row


class SchemaConnection:
    def __init__(self, path_hash_column, state_column):
        self.path_hash_column = path_hash_column
        self.state_column = state_column
        self.queries = []
        self.committed = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return None

    def cursor(self, *_args):
        return SchemaCursor(self)

    async def commit(self):
        self.committed = True


class SchemaPool:
    def __init__(self, connection):
        self.connection = connection

    def acquire(self):
        return self.connection


def test_legacy_worktree_schema_is_repaired():
    connection = SchemaConnection(
        path_hash_column=None,
        state_column=("state", "enum('creating','active')", "NO", None, None, ""),
    )
    database = Database()
    database._pool = SchemaPool(connection)

    asyncio.run(database._ensure_worktree_schema_compatibility())

    assert "alter table worktrees add column path_hash char(64) null" in connection.queries
    assert any(
        query.startswith("update worktrees set path_hash = sha2(worktree_path, 256)")
        for query in connection.queries
    )
    assert (
        "alter table worktrees modify column path_hash char(64) not null"
        in connection.queries
    )
    assert (
        "alter table worktrees modify column state varchar(24) not null"
        in connection.queries
    )
    assert connection.committed


def test_current_worktree_schema_needs_no_ddl():
    connection = SchemaConnection(
        path_hash_column=("path_hash", "char(64)", "NO", "", None, ""),
        state_column=("state", "varchar(24)", "NO", None, None, ""),
    )
    database = Database()
    database._pool = SchemaPool(connection)

    asyncio.run(database._ensure_worktree_schema_compatibility())

    assert not any(query.startswith("alter table") for query in connection.queries)
    assert not any(query.startswith("update worktrees") for query in connection.queries)
    assert connection.committed
