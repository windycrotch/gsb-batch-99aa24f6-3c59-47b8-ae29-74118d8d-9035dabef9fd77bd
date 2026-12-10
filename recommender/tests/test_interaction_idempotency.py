import pytest

from shared.db.models import Interaction, Product
from shared.db.repo import DuplicateInteractionError, record_interaction


def _purchase_event(event_id, user_id=1, product_id="product-1"):
    return {
        "event_id": event_id,
        "type": "purchase",
        "data": {"user_id": user_id, "product_id": product_id},
    }


def test_record_interaction_persists_new_event(db_session):
    event = _purchase_event("purchase:10:product-1")

    created = record_interaction(db_session, event)

    assert created is True
    rows = db_session.query(Interaction).all()
    assert len(rows) == 1
    assert rows[0].event_id == "purchase:10:product-1"
    assert rows[0].interaction_type == "purchase"
    assert rows[0].user_id == "1"


def test_redelivered_event_is_idempotent_no_duplicate_row(db_session):
    event = _purchase_event("purchase:11:product-1")

    assert record_interaction(db_session, event) is True

    # The outbox relay's at-least-once redelivery carries the same event_id.
    with pytest.raises(DuplicateInteractionError):
        record_interaction(db_session, event)
    with pytest.raises(DuplicateInteractionError):
        record_interaction(db_session, event)

    rows = db_session.query(Interaction).all()
    assert len(rows) == 1, "redelivery must not amplify into multiple interactions"
    assert rows[0].event_id == "purchase:11:product-1"


def test_distinct_events_for_same_user_and_product_are_kept(db_session):
    first = _purchase_event("purchase:12:product-1")
    second = _purchase_event("purchase:13:product-1")

    record_interaction(db_session, first)
    record_interaction(db_session, second)

    rows = db_session.query(Interaction).all()
    assert len(rows) == 2
    assert {r.event_id for r in rows} == {
        "purchase:12:product-1",
        "purchase:13:product-1",
    }


def test_legacy_event_without_event_id_still_records(db_session):
    legacy_event = {
        "type": "purchase",
        "data": {"user_id": 7, "product_id": "product-9"},
    }

    created = record_interaction(db_session, legacy_event)

    assert created is True
    row = db_session.query(Interaction).one()
    assert row.event_id is None
    assert row.product_id == "product-9"


def test_missing_user_identifier_is_rejected(db_session):
    bad_event = {"event_id": "x", "type": "purchase", "data": {"product_id": "p"}}

    with pytest.raises(ValueError):
        record_interaction(db_session, bad_event)

    assert db_session.query(Interaction).count() == 0


def test_unique_constraint_blocks_concurrent_duplicate_inserts(db_session):
    # Simulate two consumers racing past the pre-check: both build rows with
    # the same event_id. The database unique index is the final guarantee.
    event_id = "purchase:20:product-2"
    db_session.add(
        Interaction(
            user_id="1",
            product_id="product-2",
            interaction_type="purchase",
            event_id=event_id,
        )
    )
    db_session.commit()

    db_session.add(
        Interaction(
            user_id="1",
            product_id="product-2",
            interaction_type="purchase",
            event_id=event_id,
        )
    )
    from sqlalchemy.exc import IntegrityError

    with pytest.raises(IntegrityError):
        db_session.commit()
    db_session.rollback()

    assert db_session.query(Interaction).count() == 1


def test_product_relationship_unaffected_by_dedup_column(db_session):
    product = Product(
        id="product-1",
        name="Camera",
        description="dslr",
        price=99.9,
        account_id=1,
    )
    db_session.add(product)
    db_session.commit()

    record_interaction(db_session, _purchase_event("purchase:30:product-1"))

    row = db_session.query(Interaction).one()
    assert row.product.id == "product-1"
    assert row.product.name == "Camera"
