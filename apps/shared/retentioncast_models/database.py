"""SQLAlchemy database models for RetentionCast."""

from sqlalchemy import Column, DateTime, Float, Index, Integer, func
from sqlalchemy.orm import declarative_base

Base = declarative_base()


class Transaction(Base):
    """Transaction table for storing customer purchases."""

    __tablename__ = "transactions"

    id = Column(Integer, primary_key=True)
    user_id = Column(Integer, nullable=False)
    amount = Column(Float, nullable=False)
    timestamp = Column(DateTime, nullable=False)

    def __repr__(self):
        return (
            f"<Transaction(id={self.id}, user_id={self.user_id}, "
            f"amount={self.amount}, timestamp={self.timestamp})>"
        )


class RFM(Base):
    """RFM metrics table with BG/NBD model parameters."""

    __tablename__ = "rfm"

    # Primary key
    user_id = Column(Integer, primary_key=True)

    # Basic RFM metrics
    first_purchase_date = Column(DateTime, nullable=False)
    last_purchase_date = Column(DateTime, nullable=False)
    frequency = Column(Integer, nullable=False)
    total_order_value = Column(Float, nullable=False)
    avg_order_value = Column(Float, nullable=False)
    retention_campaign_target_date = Column(DateTime, nullable=True)

    # Timestamp for last update
    last_updated = Column(
        DateTime,
        nullable=False,
        server_default=func.now(),
        server_onupdate=func.now(),  # PostgreSQL-specific
    )

    # Index definition
    __table_args__ = (
        Index("idx_rfm_dates", "first_purchase_date", "last_purchase_date"),
    )

    def __repr__(self):
        return (
            f"<RFM(user_id={self.user_id}, "
            f"frequency={self.frequency}, "
            f"total_order_value={self.total_order_value}, "
            f"retention_campaign_target_date={self.retention_campaign_target_date})>"
        )
