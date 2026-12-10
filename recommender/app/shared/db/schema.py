from loguru import logger
from sqlalchemy import inspect, text
from sqlalchemy.exc import IntegrityError, OperationalError

from shared.db.models import Base
from shared.db.session import replica_engine


def ensure_schema() -> None:
    """Create tables if missing. Tolerates concurrent startup across containers."""
    try:
        Base.metadata.create_all(replica_engine, checkfirst=True)
    except (IntegrityError, OperationalError) as exc:
        logger.info("Database schema already initialized by another process")
        logger.debug("Schema init detail: {}", exc)
        replica_engine.dispose()

    _ensure_interaction_event_id()


def _ensure_interaction_event_id() -> None:
    """Additive, idempotent migration for the dedup column.

    ``create_all`` never alters an existing table, so an already-deployed
    recommender database would lack ``interactions.event_id``. This adds the
    nullable column and its unique index when absent, using the inspector so
    the same code works on PostgreSQL (production) and SQLite (tests).
    """
    inspector = inspect(replica_engine)
    if "interactions" not in inspector.get_table_names():
        return

    columns = {column["name"] for column in inspector.get_columns("interactions")}
    with replica_engine.begin() as conn:
        if "event_id" not in columns:
            logger.info("Adding interactions.event_id column")
            conn.execute(text("ALTER TABLE interactions ADD COLUMN event_id VARCHAR"))

        existing_indexes = {index["name"] for index in inspector.get_indexes("interactions")}
        if "ix_interactions_event_id" not in existing_indexes:
            logger.info("Creating unique index on interactions.event_id")
            conn.execute(
                text(
                    "CREATE UNIQUE INDEX IF NOT EXISTS ix_interactions_event_id "
                    "ON interactions (event_id)"
                )
            )
