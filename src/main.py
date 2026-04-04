"""Kafka CLI — main entry point."""

from __future__ import annotations

import sys

import typer
from kafka_cli import __version__

app = typer.Typer(
    name="kafka",
    help="CLI tool for managing Apache Kafka clusters.",
    no_args_is_help=True,
    rich_markup_mode="rich",
    add_completion=True,
)


def version_callback(value: bool) -> None:
    if value:
        typer.echo(f"kafka-cli {__version__}")
        raise typer.Exit()


@app.callback()
def main(
    version: bool = typer.Option(
        False,
        "--version",
        "-v",
        help="Show version and exit.",
        callback=version_callback,
        is_eager=True,
    ),
) -> None:
    """CLI tool for managing Apache Kafka clusters."""
    # Record command history (best-effort)
    try:
        from kafka_cli.core.history import record_command

        record_command(sys.argv[1:])
    except Exception:
        pass


# ─── Register sub-commands ───────────────────────────────────────────────────

from kafka_cli.commands.cluster import app as cluster_app  # noqa: E402
from kafka_cli.commands.config import app as config_app  # noqa: E402
from kafka_cli.commands.consume import app as consume_app  # noqa: E402
from kafka_cli.commands.group import app as group_app  # noqa: E402
from kafka_cli.commands.history import app as history_app  # noqa: E402
from kafka_cli.commands.produce import produce_command  # noqa: E402
from kafka_cli.commands.schema import app as schema_app  # noqa: E402
from kafka_cli.commands.topic import app as topic_app  # noqa: E402

app.add_typer(config_app, name="config", help="Manage cluster configurations.")
app.add_typer(cluster_app, name="cluster", help="Cluster info and health.")
app.add_typer(topic_app, name="topic", help="Topic management.")
app.add_typer(group_app, name="group", help="Consumer group management.")
app.add_typer(consume_app, name="consume", help="Consume messages from topics.")
app.add_typer(schema_app, name="schema", help="Schema Registry management.")
app.add_typer(history_app, name="history", help="Command history.")

app.command("produce")(produce_command)


# ─── Init command (top-level) ────────────────────────────────────────────────

from kafka_cli.commands.init import init_command  # noqa: E402

app.command("init", help="Interactive setup wizard.")(init_command)
