"""airque-stream: rules that turn raw aircraft positions into clean airport tracks.

Only the names below are a stable interface.
"""
from .config import load_config

__all__ = ["load_config"]
