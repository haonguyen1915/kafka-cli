"""Configuration management for ~/.kafka-cli/ directory."""

from __future__ import annotations

import os
import re
from pathlib import Path

import yaml

from kafka_cli.models.config import Config

CONFIG_DIR = Path.home() / ".kafka-cli"
CONFIG_FILE = CONFIG_DIR / "config.yaml"


def ensure_config_dir() -> None:
    """Create config directory if it doesn't exist."""
    CONFIG_DIR.mkdir(parents=True, exist_ok=True)


def load_config() -> Config:
    """Load config from YAML file, expanding environment variables."""
    if not CONFIG_FILE.exists():
        return Config()
    with open(CONFIG_FILE) as f:
        raw = f.read()
    expanded = _expand_env_vars(raw)
    data = yaml.safe_load(expanded) or {}
    return Config.model_validate(data)


def save_config(config: Config) -> None:
    """Save config to YAML file (without expanding env vars — preserves ${VAR} syntax)."""
    ensure_config_dir()
    # Read raw file to preserve env var placeholders
    data = config.model_dump(exclude_none=True)
    with open(CONFIG_FILE, "w") as f:
        yaml.dump(data, f, default_flow_style=False, sort_keys=False)


def config_exists() -> bool:
    """Check if config file exists."""
    return CONFIG_FILE.exists()


def _expand_env_vars(text: str) -> str:
    """Expand ${VAR} patterns with environment variable values."""

    def _replacer(match: re.Match[str]) -> str:
        var_name = match.group(1)
        return os.environ.get(var_name, match.group(0))

    return re.sub(r"\$\{([^}]+)}", _replacer, text)
