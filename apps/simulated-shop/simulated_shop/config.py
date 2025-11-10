"""Configuration management for Simulated Shop."""

import os
from datetime import datetime, timedelta


class Config:
    """Configuration for the transaction simulator."""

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

    # Simulation parameters
    N_USERS = int(os.getenv("SIM_N_USERS", "1000"))
    START_DATE_DAYS_AGO = int(os.getenv("SIM_START_DATE_DAYS_AGO", "30"))
    END_DATE_DAYS_AGO = int(os.getenv("SIM_END_DATE_DAYS_AGO", "0"))
    CHURN_PROBABILITY = float(os.getenv("SIM_CHURN_PROBABILITY", "0.05"))
    MIN_DELAY = float(os.getenv("SIM_MIN_DELAY", "0.01"))
    MAX_DELAY = float(os.getenv("SIM_MAX_DELAY", "0.1"))

    @classmethod
    def get_start_date(cls) -> datetime:
        """Get the simulation start date."""
        return datetime.now() - timedelta(days=cls.START_DATE_DAYS_AGO)

    @classmethod
    def get_end_date(cls) -> datetime:
        """Get the simulation end date."""
        return datetime.now() - timedelta(days=cls.END_DATE_DAYS_AGO)
