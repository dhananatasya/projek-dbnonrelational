"""Application configuration for Redis connection and cache simulation parameters."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class AppConfig:
    """Configuration for Redis connection, key namespace, and simulation TTL.

    Note: `session_ttl_seconds` is an application-level cache simulation policy,
    not an attribute derived from the public dataset.
    """

    redis_host: str = "localhost"
    redis_port: int = 6379
    redis_db: int = 0
    key_prefix: str = ""
    session_ttl_seconds: int = 3600
    pipeline_session_batch: int = 250

    @classmethod
    def from_env(cls) -> "AppConfig":
        """Build configuration from environment variables with safe defaults."""
        return cls(
            redis_host=os.getenv("REDIS_HOST", "localhost"),
            redis_port=int(os.getenv("REDIS_PORT", "6379")),
            redis_db=int(os.getenv("REDIS_DB", "0")),
            key_prefix=os.getenv("REDIS_KEY_PREFIX", ""),
            session_ttl_seconds=int(os.getenv("SESSION_TTL_SECONDS", "3600")),
            pipeline_session_batch=int(os.getenv("PIPELINE_SESSION_BATCH", "250")),
        )
