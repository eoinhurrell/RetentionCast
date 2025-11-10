"""Configuration management for RetentionCast consumer."""

import os


class Config:
    """Configuration for the RetentionCast consumer."""

    # Database configuration
    DB_HOST = os.getenv("DB_HOST", "localhost")
    DB_PORT = int(os.getenv("DB_PORT", "5432"))
    DB_USER = os.getenv("DB_USER", "postgres")
    DB_PASSWORD = os.getenv("DB_PASSWORD", "postgres")
    DB_NAME = os.getenv("DB_NAME", "postgres")

    @classmethod
    def get_database_url(cls) -> str:
        """Get the database connection URL."""
        return f"postgresql://{cls.DB_USER}:{cls.DB_PASSWORD}@{cls.DB_HOST}:{cls.DB_PORT}/{cls.DB_NAME}"

    # Kafka configuration
    KAFKA_BOOTSTRAP_SERVERS = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
    )
    KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "rfm_processor")
    KAFKA_TOPIC = os.getenv(
        "KAFKA_TOPIC", "transactions-postgres.public.transactions"
    )
    KAFKA_AUTO_OFFSET_RESET = os.getenv("KAFKA_AUTO_OFFSET_RESET", "earliest")

    # RFM Model parameters
    MODEL_R = float(os.getenv("MODEL_R", "5.449462"))
    MODEL_ALPHA = float(os.getenv("MODEL_ALPHA", "9.599969"))
    MODEL_A = float(os.getenv("MODEL_A", "1.137758"))
    MODEL_B = float(os.getenv("MODEL_B", "17.670075"))
    MODEL_BETA = float(os.getenv("MODEL_BETA", "17.670075"))

    @classmethod
    def get_model_params(cls) -> dict:
        """Get RFM model parameters as a dictionary."""
        return {
            "r": cls.MODEL_R,
            "alpha": cls.MODEL_ALPHA,
            "a": cls.MODEL_A,
            "b": cls.MODEL_B,
            "beta": cls.MODEL_BETA,
        }
