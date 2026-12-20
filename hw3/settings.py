import os
from dataclasses import dataclass


@dataclass(frozen=True)
class ModelSettings:
    delay_min: float = 0.1
    delay_max: float = 6
    failure_rate: float = 0
    timeout: float = 3
    max_concurrency: int = 0
    queue_timeout: float = 0.05

    @classmethod
    def from_env(cls) -> "ModelSettings":
        settings = cls(
            delay_min=float(os.getenv("MODEL_DELAY_MIN_S", "0.1")),
            delay_max=float(os.getenv("MODEL_DELAY_MAX_S", "6")),
            failure_rate=float(os.getenv("MODEL_FAILURE_RATE", "0")),
            timeout=float(os.getenv("MODEL_TIMEOUT_S", "3")),
            max_concurrency=int(os.getenv("MODEL_MAX_CONCURRENCY", "0")),
            queue_timeout=float(os.getenv("MODEL_QUEUE_TIMEOUT_S", "0.05")),
        )
        if not 0 <= settings.delay_min <= settings.delay_max:
            raise ValueError("Invalid model delay bounds")
        if not 0 <= settings.failure_rate <= 1:
            raise ValueError("MODEL_FAILURE_RATE must be between 0 and 1")
        if not settings.timeout > 0 or not settings.queue_timeout > 0 or settings.max_concurrency < 0:
            raise ValueError("Invalid model timeout or concurrency")
        return settings


DB_ACQUIRE_TIMEOUT = 0.25
