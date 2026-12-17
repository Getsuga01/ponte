"""Shared configuration using Pydantic Settings."""

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class BaseConfig(BaseSettings):
    """Base configuration shared by all services."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Database
    database_url: str = "postgresql+asyncpg://erp_user:erp_pass@localhost:5432/erp_db"
    crm_database_url: str = "postgresql+asyncpg://crm_user:crm_pass@localhost:5433/crm_db"

    # RabbitMQ
    rabbitmq_url: str = "amqp://guest:guest@localhost:5672/"

    # Service URLs
    erp_service_url: str = "http://localhost:8001"
    crm_service_url: str = "http://localhost:8002"
    sync_service_url: str = "http://localhost:8003"

    # OpenTelemetry
    otel_exporter_otlp_endpoint: str = "http://localhost:4317"
    otel_service_name: str = "ponte-service"

    # Logging
    log_level: str = "INFO"


class ERPConfig(BaseConfig):
    """ERP Simulator configuration."""

    model_config = SettingsConfigDict(env_prefix="ERP_")

    database_url: str = "postgresql+asyncpg://erp_user:erp_pass@localhost:5432/erp_db"
    service_name: str = "erp-sim"
    port: int = 8000


class CRMConfig(BaseConfig):
    """CRM Simulator configuration."""

    model_config = SettingsConfigDict(env_prefix="CRM_")

    database_url: str = "postgresql+asyncpg://crm_user:crm_pass@localhost:5433/crm_db"
    service_name: str = "crm-sim"
    port: int = 8000


class SyncConfig(BaseConfig):
    """Sync Service configuration."""

    model_config = SettingsConfigDict(env_prefix="SYNC_")

    database_url: str = "postgresql+asyncpg://crm_user:crm_pass@localhost:5433/crm_db"
    erp_database_url: str = "postgresql+asyncpg://erp_user:erp_pass@localhost:5432/erp_db"
    service_name: str = "sync"
    port: int = 8000


@lru_cache
def get_erp_config() -> ERPConfig:
    """Get cached ERP configuration."""
    return ERPConfig()


@lru_cache
def get_crm_config() -> CRMConfig:
    """Get cached CRM configuration."""
    return CRMConfig()


@lru_cache
def get_sync_config() -> SyncConfig:
    """Get cached Sync configuration."""
    return SyncConfig()


@lru_cache
def get_base_config() -> BaseConfig:
    """Get cached base configuration."""
    return BaseConfig()
