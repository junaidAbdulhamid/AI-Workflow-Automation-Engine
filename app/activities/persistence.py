"""Database access for activities (worker side).

Activities that write to PostgreSQL share one lazily created engine per worker
process, built from ``DATABASE_URL``. Workflow code never imports this module
(workflows do no I/O). Tests point it at the test database with
``configure``.
"""

from __future__ import annotations

from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.db.session import create_engine, create_session_factory

_engine: AsyncEngine | None = None
_factory: async_sessionmaker[AsyncSession] | None = None
_owned = False


def configure(engine: AsyncEngine | None) -> None:
    """Use ``engine`` for activity sessions (None: back to lazy creation)."""
    global _engine, _factory, _owned
    _engine = engine
    _factory = create_session_factory(engine) if engine is not None else None
    _owned = False


def session_factory() -> async_sessionmaker[AsyncSession]:
    global _engine, _factory, _owned
    if _factory is None:
        from app.settings import get_settings

        _engine = create_engine(get_settings().database_url)
        _factory = create_session_factory(_engine)
        _owned = True
    return _factory


async def dispose() -> None:
    """Close the engine this module created (worker shutdown)."""
    global _engine, _factory, _owned
    if _engine is not None and _owned:
        await _engine.dispose()
    _engine = None
    _factory = None
    _owned = False
