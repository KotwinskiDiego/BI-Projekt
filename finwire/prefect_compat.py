from __future__ import annotations

import logging

try:
    from prefect import flow, task
    from prefect.logging import get_logger as prefect_get_logger
except ImportError:
    def flow(func=None, **kwargs):
        def decorator(f):
            return f

        return decorator if func is None else decorator(func)

    def task(func=None, **kwargs):
        def decorator(f):
            return f

        return decorator if func is None else decorator(func)

    def prefect_get_logger(name=None):
        return logging.getLogger(name)
