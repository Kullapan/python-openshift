import os
from typing import Optional
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class AppSettings(BaseSettings):
    # API Configurations
    API_BASE_URL: str = Field(
        default="https://httpbin.org",
        description="Base URL for the external REST API"
    )
    API_TIMEOUT_SECONDS: float = Field(
        default=10.0,
        description="Timeout for API requests in seconds"
    )

    # Kafka Configurations
    KAFKA_BOOTSTRAP_SERVERS: str = Field(
        default="localhost:9092",
        description="Comma-separated list of Kafka broker hosts"
    )
    KAFKA_TOPIC: str = Field(
        default="enterprise-events",
        description="Kafka topic name to produce and consume from"
    )
    KAFKA_CONSUMER_GROUP_ID: str = Field(
        default="openshift-prototype-group",
        description="Kafka consumer group ID"
    )
    
    # Kafka Security Configurations (SASL/SSL support)
    KAFKA_SECURITY_PROTOCOL: str = Field(
        default="PLAINTEXT",
        description="Security protocol used to communicate with brokers (e.g. PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL)"
    )
    KAFKA_SASL_MECHANISM: Optional[str] = Field(
        default=None,
        description="SASL mechanism for authentication (e.g. PLAIN, SCRAM-SHA-256, SCRAM-SHA-512)"
    )
    KAFKA_SASL_USERNAME: Optional[str] = Field(
        default=None,
        description="SASL username for authentication"
    )
    KAFKA_SASL_PASSWORD: Optional[str] = Field(
        default=None,
        description="SASL password for authentication"
    )

    # AWS S3 Configurations
    AWS_S3_BUCKET: str = Field(
        default="my-enterprise-bucket",
        description="Target AWS S3 bucket name"
    )
    AWS_DEFAULT_REGION: str = Field(
        default="us-east-1",
        description="Target AWS S3 region"
    )
    AWS_S3_ENDPOINT_URL: Optional[str] = Field(
        default=None,
        description="Override endpoint URL for S3 (useful for VPC endpoints or localstack)"
    )
    AWS_ACCESS_KEY_ID: Optional[str] = Field(
        default=None,
        description="AWS access key ID (optional if using IAM roles)"
    )
    AWS_SECRET_ACCESS_KEY: Optional[str] = Field(
        default=None,
        description="AWS secret access key (optional if using IAM roles)"
    )

    # PostgreSQL Database Configurations
    DB_HOST: str = Field(
        default="localhost",
        description="PostgreSQL database host"
    )
    DB_PORT: int = Field(
        default=5432,
        description="PostgreSQL database port"
    )
    DB_NAME: str = Field(
        default="postgres",
        description="PostgreSQL database name"
    )
    DB_USER: str = Field(
        default="postgres",
        description="PostgreSQL database username"
    )
    DB_PASSWORD: str = Field(
        default="postgres",
        description="PostgreSQL database password"
    )
    
    # Custom SQLAlchemy Database URL (if provided, overrides separate DB_* credentials)
    DATABASE_URL: Optional[str] = Field(
        default=None,
        description="Complete PostgreSQL connection URI (e.g. postgresql://user:password@host:port/dbname)"
    )

    # Pool Configurations
    DB_POOL_SIZE: int = Field(
        default=5,
        description="Number of connections to keep open in the PostgreSQL pool"
    )
    DB_MAX_OVERFLOW: int = Field(
        default=10,
        description="Number of connections that can be opened beyond DB_POOL_SIZE"
    )

    @property
    def sqlalchemy_db_url(self) -> str:
        """Returns a valid SQLAlchemy-compatible connection URL."""
        if self.DATABASE_URL:
            if self.DATABASE_URL.startswith("postgres://"):
                return self.DATABASE_URL.replace("postgres://", "postgresql://", 1)
            return self.DATABASE_URL
        return f"postgresql://{self.DB_USER}:{self.DB_PASSWORD}@{self.DB_HOST}:{self.DB_PORT}/{self.DB_NAME}"

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore"
    )


# Instantiate settings
settings = AppSettings()
