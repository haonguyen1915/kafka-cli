"""kafka history — Command history management."""

from __future__ import annotations

from typing import Optional

import typer

from kafka_cli.ui import info, success

app = typer.Typer(invoke_without_command=True)


@app.callback()
def history_default(
    ctx: typer.Context,
    limit: int = typer.Option(20, "--limit", "-n", help="Max entries to show"),
) -> None:
    """Show recent command history."""
    if ctx.invoked_subcommand is not None:
        return

    from kafka_cli.core.history import get_history
    from kafka_cli.ui.tables import print_history_table

    entries = get_history(limit=limit)
    if not entries:
        info("No command history yet.")
        raise typer.Exit(0)

    print_history_table(entries)


@app.command("open")
def history_open(
    editor: Optional[str] = typer.Option(None, "--editor", "-e", help="Editor: vim, nano, code"),
) -> None:
    """Open history file in an editor."""
    import os
    import shutil
    import subprocess

    from kafka_cli.core.history import HISTORY_FILE

    if not HISTORY_FILE.exists():
        info("No history file yet.")
        raise typer.Exit(0)

    if editor is None:
        from kafka_cli.ui.prompts import select_from_list

        # Build choices from available editors
        editors = [
            ("vim", "vim"),
            ("nano", "nano"),
            ("code (VSCode)", "code"),
        ]
        env_editor = os.environ.get("EDITOR")
        if env_editor and shutil.which(env_editor) and env_editor not in ("vim", "nano", "code"):
            editors.insert(0, (f"{env_editor} ($EDITOR)", env_editor))

        available = [(label, cmd) for label, cmd in editors if shutil.which(cmd)]
        if not available:
            from kafka_cli.ui import error
            error("No editor found. Install vim, nano, or code, or set $EDITOR.")
            raise typer.Exit(1)

        if len(available) == 1:
            editor = available[0][1]
        else:
            selected = select_from_list("Open with:", [label for label, _ in available])
            if selected is None:
                raise typer.Exit(0)
            editor = next(cmd for label, cmd in available if label == selected)

    # Record resolved command
    try:
        from kafka_cli.core.history import replace_last_command
        replace_last_command(f"kafka history open --editor {editor}")
    except Exception:
        pass

    try:
        subprocess.run([editor, str(HISTORY_FILE)], check=True)
    except FileNotFoundError:
        from kafka_cli.ui import error
        error(f"Editor '{editor}' not found. Install it or use --editor to pick another.")
        raise typer.Exit(1)
    except subprocess.CalledProcessError as e:
        from kafka_cli.ui import error
        error(f"Editor exited with error: {e}")
        raise typer.Exit(1)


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
