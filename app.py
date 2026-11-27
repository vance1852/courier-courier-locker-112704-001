"""Conventional application entry alias.

The implementation lives in :mod:`service` and :mod:`locker`; this module lets
callers use either ``python3 app.py`` or ``from app import create_server``.
"""

from locker import LockerService, analyze_scene, build_state, process_observations
from service import create_server, create_service, main

__all__ = [
    "LockerService",
    "analyze_scene",
    "build_state",
    "process_observations",
    "create_server",
    "create_service",
    "main",
]


if __name__ == "__main__":
    main()
