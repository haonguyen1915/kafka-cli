"""kafka history — Command history management."""

from __future__ import annotations

from typing import Optional

import typer

from kafka_cli.ui import info, success

app = typer.Typer(no_args_is_help=True)


@app.command("list")
def history_list(
    limit: int = typer.Option(20, "--limit", "-n", help="Max entries to show"),
) -> None:
    """Show recent command history."""
    from kafka_cli.core.history import get_history
    from kafka_cli.ui.tables import print_history_table

    entries = get_history(limit=limit)
    if not entries:
        info("No command history yet.")
        raise typer.Exit(0)

    print_history_table(entries)


@app.command("clear")
def history_clear(
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation"),
) -> None:
    """Clear command history."""
    from kafka_cli.core.history import clear_history
    from kafka_cli.ui.prompts import confirm

    if not yes:
        if not confirm("Clear all command history?", default=False):
            raise typer.Exit(0)

    clear_history()
    success("Command history cleared.")
