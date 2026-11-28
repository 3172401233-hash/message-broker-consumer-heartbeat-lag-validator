"""Simulated message-broker consumer-group liveness validator.

All broker state in this package is simulated in memory; nothing here
talks to a real broker. See README.md.
"""

from .coordinator import GroupCoordinator, Config

__all__ = ["GroupCoordinator", "Config"]
