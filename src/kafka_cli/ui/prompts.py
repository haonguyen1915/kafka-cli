"""Questionary prompt wrappers for interactive CLI."""

from __future__ import annotations

from typing import Any

import questionary
from questionary import Style

custom_style = Style(
    [
        ("qmark", "fg:cyan bold"),
        ("question", "fg:white bold"),
        ("answer", "fg:green bold"),
        ("pointer", "fg:cyan bold"),
        ("highlighted", "fg:cyan bold"),
        ("selected", "fg:green"),
        ("separator", "fg:white"),
        ("instruction", "fg:white"),
        ("text", "fg:white"),
    ]
)


def select_from_list(
    message: str,
    choices: list[str],
) -> str | None:
    """Single selection from a list."""
    result = questionary.select(
        message,
        choices=choices,
        style=custom_style,
    ).ask()
    return result


def fuzzy_select(
    message: str,
    choices: list[str],
    default: str = "",
) -> str | None:
    """Fuzzy autocomplete selection — type to filter, tab to complete."""
    result = questionary.autocomplete(
        message,
        choices=choices,
        default=default,
        style=custom_style,
        match_middle=True,
    ).ask()
    return result


def select_multiple(
    message: str,
    choices: list[str],
) -> list[str] | None:
    """Multi-select with checkboxes."""
    result = questionary.checkbox(
        message,
        choices=choices,
        style=custom_style,
    ).ask()
    return result


def text_input(
    message: str,
    default: str = "",
    validate: Any = None,
) -> str | None:
    """Text input with optional validation and default."""
    kwargs: dict[str, Any] = {
        "message": message,
        "default": default,
        "style": custom_style,
    }
    if validate is not None:
        kwargs["validate"] = validate
    result = questionary.text(**kwargs).ask()
    return result


def confirm(message: str, default: bool = True) -> bool | None:
    """Yes/No confirmation."""
    result = questionary.confirm(
        message,
        default=default,
        style=custom_style,
    ).ask()
    return result


def password_input(message: str) -> str | None:
    """Password input (masked)."""
    result = questionary.password(
        message,
        style=custom_style,
    ).ask()
    return result
