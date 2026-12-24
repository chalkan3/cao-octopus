"""Async MySQL (Dolt) connection pool using aiomysql.

Controls the Dolt SQL server lifecycle automatically: starts Dolt, initializes
the repository if missing, creates the target database if needed, applies the
schema migrations, and waits for MySQL to accept connections.
"""

import asyncio
import os
import shutil
import subprocess
from pathlib import Path
from typing import Any, Optional

import aiomysql

_DEFAULT_DSN = "mysql://root@127.0.0.1:3306/octopus"
_DOLT_DATA_DIR = Path(os.environ.get("OCTOPUS_DATA_DIR", "/tmp/octopus-data")) / "octopus"


def _database_url() -> str:
    return (
        os.environ.get("OCTOPUS_DATABASE_URL")
        or os.environ.get("DATABASE_URL")
        or _DEFAULT_DSN
    )


def _parse_dsn(dsn: str) -> dict[str, Any]:
    """Parse a MySQL DSN into aiomysql connection kwargs."""
    if "://" in dsn:
        _, rest = dsn.split("://", 1)
    else:
        rest = dsn
    auth, _, hostpart = rest.partition("@")
    if auth:
        user, _, password = auth.partition(":")
    else:
        user = "root"
        password = ""
    hostpart, _, dbname = hostpart.partition("/")
    host, _, port = hostpart.partition(":")
    kwargs: dict[str, Any] = {
        "host": host or "127.0.0.1",
        "port": int(port) if port else 3306,
        "user": user,
        "password": password,
        "db": dbname or "octopus",
        "autocommit": False,
        "charset": "utf8mb4",
    }
    return kwargs


def _ensure_dolt_running() -> None:
    """Start Dolt SQL server and init repo if needed."""
    if shutil.which("dolt") is None:
        raise RuntimeError("dolt executable not found on PATH")

    _DOLT_DATA_DIR.mkdir(parents=True, exist_ok=True)

    # Init repo if missing
    if not (_DOLT_DATA_DIR / ".dolt").exists():
        subprocess.run(
            ["dolt", "init"],
            cwd=_DOLT_DATA_DIR,
            capture_output=True,
            timeout=30,
        )
        subprocess.run(
            ["dolt", "config", "--local", "--set", "user.name", "Octopus"],
            cwd=_DOLT_DATA_DIR,
            capture_output=True,
            timeout=10,
        )
        subprocess.run(
            ["dolt", "config", "--local", "--set", "user.email", "octopus@localhost"],
            cwd=_DOLT_DATA_DIR,
            capture_output=True,
            timeout=10,
        )

    # Start SQL server if not already running. Dolt maps each dolt repo
    # subdirectory under --data-dir to a database, so point the server at the
    # parent of the octopus repo so the ``octopus`` database is available.
    subprocess.Popen(
        ["dolt", "sql-server", "--host", "127.0.0.1", "--port", "3306",
         "--data-dir", str(_DOLT_DATA_DIR.parent)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )

    # Wait for the MySQL port to accept connections before returning.
    import socket
    import time as _time
    deadline = _time.time() + 10
    while _time.time() < deadline:
        sock = socket.socket()
        sock.settimeout(0.5)
        try:
            sock.connect(("127.0.0.1", 3306))
            sock.close()
            return
        except OSError:
            sock.close()
            _time.sleep(0.2)


def _migrations_directory() -> Path:
    configured_path = os.environ.get("OCTOPUS_MIGRATIONS_DIR")
    if configured_path:
        path = Path(configured_path).expanduser()
        if not path.is_dir():
            raise FileNotFoundError(
                f"OCTOPUS_MIGRATIONS_DIR is not a directory: {path}"
            )
        return path

    candidates = [Path(__file__).resolve().parent / "migrations", Path.cwd() / "migrations"]
    candidates.extend(parent / "migrations" for parent in Path(__file__).resolve().parents)
    for path in candidates:
        if path.is_dir():
            return path

    raise FileNotFoundError(
        "Octopus SQL migrations were not found; set OCTOPUS_MIGRATIONS_DIR"
    )


class Database:
    """Wrapper around an aiomysql connection pool."""

    def __init__(self) -> None:
        self._pool: Optional[aiomysql.Pool] = None

    async def connect(self) -> None:
        if self._pool is not None:
            return
        # Ensure Dolt is running before connecting
        try:
            _ensure_dolt_running()
        except Exception:
            # Dolt may already be running; proceed to connect
            pass
        kwargs = _parse_dsn(_database_url())
        db_name = kwargs.pop("db", "octopus")
        # Create the target database if it does not exist.
        try:
            admin_conn = await aiomysql.connect(
                host=kwargs["host"],
                port=kwargs["port"],
                user=kwargs["user"],
                password=kwargs["password"],
                autocommit=True,
                charset="utf8mb4",
            )
            try:
                async with admin_conn.cursor() as cur:
                    await cur.execute(f"CREATE DATABASE IF NOT EXISTS `{db_name}`")
            finally:
                admin_conn.close()
        except Exception:
            # Database may already exist or server not ready; proceed to connect.
            pass
        kwargs["db"] = db_name
        # Wait for MySQL to accept connections
        last_error: Optional[Exception] = None
        for _ in range(60):  # up to ~30 seconds
            try:
                self._pool = await aiomysql.create_pool(minsize=1, maxsize=10, **kwargs)
                break
            except Exception as exc:
                last_error = exc
                await asyncio.sleep(0.5)
        if self._pool is None:
            raise last_error or RuntimeError("could not connect to Dolt MySQL")
        # Apply pending schema migrations.
        await self._apply_migrations()

    async def _apply_migrations(self) -> None:
        """Apply pending SQL migrations from the migrations directory."""
        migrations_dir = _migrations_directory()
        async with self.pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    """
                    CREATE TABLE IF NOT EXISTS schema_migrations(
                        version BIGINT PRIMARY KEY,
                        applied_at DATETIME(6) NOT NULL
                    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
                    """
                )
                await cur.execute("SELECT version FROM schema_migrations")
                applied = {row[0] for row in await cur.fetchall()}
        for path in sorted(migrations_dir.glob("*.sql")):
            version = int(path.stem.split("_")[0])
            if version in applied:
                continue
            sql = path.read_text(encoding="utf-8")
            statements = [s.strip() for s in sql.split(";") if s.strip()]
            async with self.pool.acquire() as conn:
                async with conn.cursor() as cur:
                    for stmt in statements:
                        await cur.execute(stmt)
                    await cur.execute(
                        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, UTC_TIMESTAMP(6))",
                        (version,),
                    )
                await conn.commit()
        await self._ensure_worktree_schema_compatibility()

    async def _ensure_worktree_schema_compatibility(self) -> None:
        """Repair worktree tables created by older, incompatible migrations."""
        async with self.pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute("SHOW COLUMNS FROM worktrees LIKE 'path_hash'")
                path_hash_column = await cur.fetchone()
                if path_hash_column is None:
                    await cur.execute(
                        "ALTER TABLE worktrees ADD COLUMN path_hash CHAR(64) NULL"
                    )

                if path_hash_column is None or path_hash_column[2] == "YES":
                    await cur.execute(
                        "UPDATE worktrees SET path_hash = SHA2(worktree_path, 256) "
                        "WHERE path_hash IS NULL"
                    )
                    await cur.execute(
                        "ALTER TABLE worktrees MODIFY COLUMN path_hash CHAR(64) NOT NULL"
                    )

                await cur.execute("SHOW COLUMNS FROM worktrees LIKE 'state'")
                state_column = await cur.fetchone()
                if state_column is None:
                    raise RuntimeError("worktrees table is missing its state column")
                if str(state_column[1]).lower().startswith("enum("):
                    await cur.execute(
                        "ALTER TABLE worktrees MODIFY COLUMN state VARCHAR(24) NOT NULL"
                    )
            await conn.commit()

    async def disconnect(self) -> None:
        if self._pool is not None:
            self._pool.close()
            await self._pool.wait_closed()
            self._pool = None

    @property
    def pool(self) -> aiomysql.Pool:
        if self._pool is None:
            raise RuntimeError("database not connected")
        return self._pool

    async def health(self) -> bool:
        try:
            async with self.pool.acquire() as conn:
                async with conn.cursor() as cur:
                    await cur.execute("SELECT 1")
                    await cur.fetchone()
            return True
        except Exception:
            return False

    async def acquire(self) -> aiomysql.Connection:
        return await self.pool.acquire()


db = Database()
