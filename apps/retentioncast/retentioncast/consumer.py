"""RFM Debezium consumer for processing transaction events."""

import json
import logging
import sys
from datetime import datetime, timedelta
from typing import Any, Dict

from confluent_kafka import Consumer, KafkaError
from sqlalchemy import create_engine, func
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import sessionmaker

from retentioncast_models import Base, RFM, RFMCalculator
from retentioncast.config import Config

# Set up logging
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


class RFMDebeziumConsumer:
    """Kafka consumer for processing transactions and updating RFM metrics."""

    def __init__(
        self,
        bootstrap_servers: str,
        group_id: str,
        topics: list[str],
        database_url: str,
        model_params: dict,
        auto_offset_reset: str = "earliest",
    ):
        """Initialize the RFM Debezium consumer."""
        self.topics = topics
        self.running = False

        # Configure Kafka consumer
        self.consumer = Consumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": group_id,
                "auto.offset.reset": auto_offset_reset,
                "enable.auto.commit": False,
            }
        )

        # Initialize database connection
        self.engine = create_engine(database_url)
        Base.metadata.create_all(self.engine)
        Session = sessionmaker(bind=self.engine)
        self.session = Session()

        # Initialize RFM calculator
        self.calculator = RFMCalculator(**model_params)

        logger.info(f"Initialized consumer with topics: {topics}")
        logger.info(f"Database: {database_url.split('@')[1]}")  # Hide credentials
        logger.info(f"Model params: {model_params}")

    def update_rfm_metrics(self, user_id: int, amount: float, timestamp: datetime):
        """
        Update RFM metrics for a user based on a new transaction.
        Uses UPSERT pattern to handle both new and existing users.
        """
        try:
            # Get current RFM values if they exist
            current_rfm = (
                self.session.query(
                    RFM.user_id,
                    RFM.first_purchase_date,
                    RFM.last_purchase_date,
                    RFM.frequency,
                    RFM.total_order_value,
                    RFM.avg_order_value,
                    RFM.retention_campaign_target_date,
                    func.floor(
                        func.extract(
                            "epoch", func.current_timestamp() - RFM.first_purchase_date
                        )
                        / 86400
                    ).label("recency_days"),
                    func.floor(
                        func.extract(
                            "epoch", func.current_timestamp() - RFM.last_purchase_date
                        )
                        / 86400
                    ).label("T_days"),
                )
                .filter(RFM.user_id == user_id)
                .first()
            )

            if current_rfm:
                # Update existing metrics
                new_frequency = current_rfm.frequency + 1
                new_total_order_value = current_rfm.total_order_value + amount
                new_avg_order = new_total_order_value / new_frequency
                new_retention_campaign_target_date = None

                target_age = self.calculator.find_age_below_probability(
                    float(current_rfm.frequency + 1), float(current_rfm.recency_days)
                )
                if target_age:
                    new_retention_campaign_target_date = (
                        current_rfm.first_purchase_date
                        + timedelta(minutes=int(target_age * 24 * 60))
                    )

                stmt = insert(RFM).values(
                    user_id=user_id,
                    first_purchase_date=current_rfm.first_purchase_date,
                    last_purchase_date=timestamp,
                    frequency=new_frequency,
                    total_order_value=new_total_order_value,
                    avg_order_value=new_avg_order,
                    retention_campaign_target_date=new_retention_campaign_target_date,
                    last_updated=datetime.now(),
                )

                stmt = stmt.on_conflict_do_update(
                    index_elements=["user_id"],
                    set_={
                        "last_purchase_date": stmt.excluded.last_purchase_date,
                        "frequency": stmt.excluded.frequency,
                        "total_order_value": stmt.excluded.total_order_value,
                        "avg_order_value": stmt.excluded.avg_order_value,
                        "retention_campaign_target_date": stmt.excluded.retention_campaign_target_date,
                        "last_updated": stmt.excluded.last_updated,
                    },
                )
            else:
                # Create new RFM entry
                stmt = insert(RFM).values(
                    user_id=user_id,
                    first_purchase_date=timestamp,
                    last_purchase_date=timestamp,
                    frequency=0,
                    total_order_value=amount,
                    avg_order_value=amount,
                    retention_campaign_target_date=None,
                    last_updated=datetime.now(),
                )

            self.session.execute(stmt)
            self.session.commit()

            if current_rfm:
                logger.info(
                    f"Updated RFM metrics for user {user_id}: "
                    f"target_date={new_retention_campaign_target_date}"
                )
            else:
                logger.info(f"Created RFM metrics for user {user_id}")

        except Exception as e:
            logger.error(f"Error updating RFM metrics for user {user_id}: {str(e)}")
            self.session.rollback()
            raise

    def process_transaction(self, payload: Dict[str, Any]):
        """Process a transaction event from Debezium."""
        try:
            user_id = payload.get("user_id")
            amount = payload.get("amount")
            timestamp = payload.get("timestamp")

            if not all([user_id, amount, timestamp]):
                logger.warning("Missing required transaction fields")
                return

            # Parse timestamp (microseconds to datetime)
            timestamp = datetime.fromtimestamp(timestamp / 1000000)

            # Update RFM metrics
            self.update_rfm_metrics(user_id, amount, timestamp)

        except Exception as e:
            logger.error(f"Error processing transaction: {str(e)}")
            raise

    def start(self):
        """Start consuming messages."""
        try:
            self.consumer.subscribe(self.topics)
            logger.info(f"Subscribed to topics: {', '.join(self.topics)}")
            self.running = True

            while self.running:
                msg = self.consumer.poll(1.0)

                if msg is None:
                    continue

                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    logger.error(f"Kafka error: {msg.error()}")
                    continue

                try:
                    # Parse and process the message
                    value = json.loads(msg.value().decode("utf-8"))
                    payload = value.get("payload")
                    self.process_transaction(payload)
                    self.consumer.commit(msg)

                except json.JSONDecodeError as e:
                    logger.error(f"Failed to parse message: {str(e)}")
                except Exception as e:
                    logger.error(f"Error processing message: {str(e)}")

        except Exception as e:
            logger.error(f"Fatal error: {str(e)}")
            raise
        finally:
            logger.info("Closing consumer...")
            self.session.close()
            self.consumer.close()

    def stop(self):
        """Stop the consumer gracefully."""
        logger.info("Stop signal received")
        self.running = False


def main():
    """Main entry point for the consumer."""
    consumer = RFMDebeziumConsumer(
        bootstrap_servers=Config.KAFKA_BOOTSTRAP_SERVERS,
        group_id=Config.KAFKA_GROUP_ID,
        topics=[Config.KAFKA_TOPIC],
        database_url=Config.get_database_url(),
        model_params=Config.get_model_params(),
        auto_offset_reset=Config.KAFKA_AUTO_OFFSET_RESET,
    )

    try:
        consumer.start()
    except KeyboardInterrupt:
        logger.info("Shutting down...")
        consumer.stop()
    except Exception as e:
        logger.error(f"Fatal error: {str(e)}")
        sys.exit(1)


if __name__ == "__main__":
    main()
