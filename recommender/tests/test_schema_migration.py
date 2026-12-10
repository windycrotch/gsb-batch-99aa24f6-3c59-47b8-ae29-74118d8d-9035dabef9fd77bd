from sqlalchemy import inspect, text

from shared.db.schema import _ensure_interaction_event_id
from shared.db.session import replica_engine


def test_migration_adds_event_id_to_legacy_interactions_table():
    inspector = inspect(replica_engine)

    # Simulate a pre-upgrade deployment: an interactions table without the
    # dedup column (and no products dependency for this isolated scenario).
    with replica_engine.begin() as conn:
        conn.execute(text("DROP TABLE IF EXISTS interactions"))
        conn.execute(
            text(
                "CREATE TABLE interactions ("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, "
                "user_id VARCHAR, product_id VARCHAR, "
                "interaction_type VARCHAR, timestamp DATETIME)"
            )
        )

    before = {c["name"] for c in inspect(replica_engine).get_columns("interactions")}
    assert "event_id" not in before

    # Run the migration (must be idempotent on repeat).
    _ensure_interaction_event_id()
    _ensure_interaction_event_id()

    inspector = inspect(replica_engine)
    after = {c["name"] for c in inspector.get_columns("interactions")}
    assert "event_id" in after

    index_names = {idx["name"] for idx in inspector.get_indexes("interactions")}
    assert "ix_interactions_event_id" in index_names

    # The created index must actually enforce uniqueness.
    with replica_engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO interactions (user_id, product_id, interaction_type, event_id) "
                "VALUES ('1', 'p1', 'purchase', 'evt-1')"
            )
        )
    import pytest
    from sqlalchemy.exc import IntegrityError

    with pytest.raises(IntegrityError):
        with replica_engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO interactions (user_id, product_id, interaction_type, event_id) "
                    "VALUES ('1', 'p1', 'purchase', 'evt-1')"
                )
            )

    # Legacy rows are allowed to have a NULL event_id (backwards compatible).
    with replica_engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO interactions (user_id, product_id, interaction_type, event_id) "
                "VALUES ('2', 'p2', 'view', NULL)"
            )
        )

    # Clean up the legacy table so this self-contained test does not leave a
    # foreign-key-free table behind for other tests sharing the in-memory DB.
    with replica_engine.begin() as conn:
        conn.execute(text("DROP TABLE interactions"))
