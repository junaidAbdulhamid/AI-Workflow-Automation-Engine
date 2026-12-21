"""Database spans without statement text, arguments, or connection strings."""

from time import perf_counter

from sqlalchemy import event

from app.observability.runtime import observe, span


def attach_engine(engine) -> None:
    def finish(context, failed: bool) -> None:
        state = getattr(context, "_engine_observation", None)
        if state is None:
            return
        context._engine_observation = None
        started, manager, current = state
        if failed and current is not None:
            current.set_attribute("db.failed", True)
        manager.__exit__(None, None, None)
        observe(
            "engine_db_duration",
            perf_counter() - started,
            {"outcome": "error" if failed else "ok"},
        )

    @event.listens_for(engine.sync_engine, "before_cursor_execute")
    def before(conn, cursor, statement, parameters, context, executemany):
        manager = span("postgres.execute", {"db.system.name": "postgresql"})
        context._engine_observation = (perf_counter(), manager, manager.__enter__())

    @event.listens_for(engine.sync_engine, "after_cursor_execute")
    def after(conn, cursor, statement, parameters, context, executemany):
        finish(context, False)

    @event.listens_for(engine.sync_engine, "handle_error")
    def on_error(context):
        finish(context.execution_context, True)
