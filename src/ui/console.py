"""Rich console setup and helper functions."""

from __future__ import annotations

from rich.console import Console
from rich.theme import Theme

custom_theme = Theme(
    {
        "info": "cyan",
        "success": "green",
        "warning": "yellow",
        "error": "red bold",
        "highlight": "cyan bold",
        "dim": "dim",
        "kafka": "bold green",
        "broker": "bold blue",
        "topic": "bold magenta",
        "offset": "yellow",
    }
)

console = Console(theme=custom_theme)


def success(message: str) -> None:
    console.print(f"✓ {message}", style="success")


def error(message: str) -> None:
    console.print(f"✗ {message}", style="error")


def warning(message: str) -> None:
    console.print(f"⚠ {message}", style="warning")


def info(message: str) -> None:
    console.print(f"ℹ {message}", style="info")


def print_header(text: str) -> None:
    console.print(f"\n[bold]{text}[/bold]")


def print_detail(label: str, value: str) -> None:
    console.print(f"  {label}: [highlight]{value}[/highlight]")
