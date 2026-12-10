import json

from kafka import KafkaConsumer
from kafka.errors import KafkaError
from loguru import logger
import requests

from shared.config.settings import (
    INTERACTION_EVENTS_TOPIC,
    KAFKA_SERVER,
    PRODUCT_EVENTS_TOPIC,
)
from shared.db.repo import (
    DuplicateInteractionError,
    create_or_update_product,
    create_product,
    delete_product_by_id,
    get_product_by_id,
    record_interaction,
)
from shared.db.session import get_session
from shared.kafka.utils import product_is_created_or_updated, product_is_deleted
from shared.product.utils import fetch_product_by_id


def start_kafka_consumer() -> None:
    # Manual offset management: an offset is only committed after the message
    # has been durably handled, so a crash mid-processing leads to a redelivery
    # (handled idempotently via event_id) rather than a lost interaction.
    consumer = KafkaConsumer(
        PRODUCT_EVENTS_TOPIC,
        INTERACTION_EVENTS_TOPIC,
        bootstrap_servers=KAFKA_SERVER,
        group_id="recommender-sync",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )

    for message in consumer:
        try:
            event = json.loads(message.value)
        except (json.JSONDecodeError, TypeError, UnicodeDecodeError) as exc:
            # Poison message: retrying unchanged can never succeed, so log it
            # loudly and advance the offset instead of wedging the partition.
            logger.error(
                "Dropping malformed message topic={} partition={} offset={}: {}",
                message.topic,
                message.partition,
                message.offset,
                exc,
            )
            consumer.commit()
            continue

        try:
            if message.topic == PRODUCT_EVENTS_TOPIC:
                _handle_product_event(event)
            elif message.topic == INTERACTION_EVENTS_TOPIC:
                _handle_interaction_event(event)
            else:
                logger.warning("Ignoring message from unknown topic: {}", message.topic)
        except Exception as exc:  # noqa: BLE001 - keep the consumer alive, retry the message
            # Do not commit: the next poll redelivers the same message. All
            # handlers are idempotent, so redelivery converges without
            # duplicates. A short pause limits hot-looping on a persistent
            # downstream outage.
            logger.exception(
                "Failed to process message topic={} partition={} offset={}, "
                "it will be retried: {}",
                message.topic,
                message.partition,
                message.offset,
                exc,
            )
            consumer.poll(timeout_ms=1000)
            continue

        try:
            consumer.commit()
        except KafkaError as exc:
            # The work is already durable; a failed commit only means a
            # harmless idempotent redelivery on the next run.
            logger.warning("Offset commit failed, redelivery will be deduplicated: {}", exc)


def _handle_product_event(event: dict) -> None:
    with get_session() as session:
        if product_is_created_or_updated(event):
            product_data = event["data"]
            logger.info(
                "Processing product event {} for product ID: {}",
                event["type"],
                product_data["product_id"],
            )
            create_or_update_product(session, product_data)
        elif product_is_deleted(event):
            delete_product_by_id(session, event["data"]["product_id"])
        else:
            logger.warning("Unrecognized product event type: {}", event.get("type"))


def _handle_interaction_event(event: dict) -> None:
    with get_session() as session:
        try:
            record_interaction(session, event)
        except DuplicateInteractionError:
            # Redelivered event: the interaction already exists. This is the
            # expected dedup path — no new row, no amplification. Enrichment
            # below still runs so a retry can complete work the first delivery
            # may have missed.
            logger.info("Ignoring duplicate interaction event: {}", event.get("event_id"))

        product_id = event["data"]["product_id"]
        if get_product_by_id(session, product_id):
            return

        # The interaction itself is already durable; backfilling the product
        # catalog is best-effort but retried on transient failures.
        try:
            product_data = fetch_product_by_id(product_id)
            create_product(session, product_data)
            session.commit()
        except requests.HTTPError as exc:
            session.rollback()
            status_code = getattr(getattr(exc, "response", None), "status_code", 0)
            if 500 <= status_code < 600:
                # Transient provider outage: retry the message. The unique
                # event_id makes the redelivery idempotent.
                logger.error(
                    "Transient failure fetching product {} (status {}), will retry: {}",
                    product_id, status_code, exc,
                )
                raise
            # 4xx (e.g. the product was deleted) will never succeed; keep the
            # recorded interaction and advance instead of replaying forever.
            logger.warning(
                "Product {} not available for enrichment (status {}); skipping",
                product_id, status_code,
            )
        except requests.RequestException as exc:
            session.rollback()
            logger.error(
                "Connection failure fetching product {} for event {}, will retry: {}",
                product_id, event.get("event_id"), exc,
            )
            raise


if __name__ == "__main__":
    start_kafka_consumer()
