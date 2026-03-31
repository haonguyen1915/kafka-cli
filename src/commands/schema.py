"""kafka schema — Schema Registry management."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Optional

import typer
from rich.syntax import Syntax
from rich.table import Table

from kafka_cli.core.client import KafkaClientFactory
from kafka_cli.core.context import ConfigurationError
from kafka_cli.core.schema_registry import SchemaRegistryClient, SchemaRegistryError
from kafka_cli.ui import console, error, info, success, warning
from kafka_cli.ui.console import print_detail, print_header

app = typer.Typer(no_args_is_help=True)


# ─── Helpers ──────────────────────────────────────────────────────────────────


def _record(cmd: str) -> None:
    """Record resolved command to history (best-effort)."""
    try:
        from kafka_cli.core.history import replace_last_command

        replace_last_command(cmd)
    except Exception:
        pass


def _get_factory(org: str | None, cluster: str | None) -> KafkaClientFactory:
    try:
        return KafkaClientFactory(org_override=org, cluster_override=cluster)
    except ConfigurationError as e:
        error(str(e))
        raise typer.Exit(2)


def _get_registry(factory: KafkaClientFactory) -> SchemaRegistryClient:
    """Create a SchemaRegistryClient from the current context."""
    sr = factory.context.schema_registry
    if sr is None:
        error(
            "No Schema Registry configured for this cluster.\n"
            "  Add 'schema_registry.url' to your cluster config in ~/.kafka-cli/config.yaml"
        )
        raise typer.Exit(2)

    auth: tuple[str, str] | None = None
    token: str | None = None
    if sr.auth:
        if sr.auth.token:
            token = sr.auth.token
        elif sr.auth.username and sr.auth.password:
            auth = (sr.auth.username, sr.auth.password)

    return SchemaRegistryClient(url=sr.url, auth=auth, token=token)


def _select_subject(registry: SchemaRegistryClient) -> str:
    """Interactively select a subject from the registry (fuzzy autocomplete)."""
    from kafka_cli.ui.prompts import fuzzy_select

    try:
        subjects = registry.list_subjects()
    except SchemaRegistryError as e:
        error(f"Failed to list subjects: {e}")
        raise typer.Exit(1)

    if not subjects:
        info("No subjects found in Schema Registry.")
        raise typer.Exit(0)

    info("Type to search, tab to complete")
    selected = fuzzy_select("Select subject:", sorted(subjects))
    if selected is None:
        raise typer.Exit(0)
    return selected


# ─── Commands ─────────────────────────────────────────────────────────────────


@app.command("list")
def schema_list(
    filter: Optional[str] = typer.Option(None, "--filter", "-f", help="Filter subjects (substring match)"),
    deleted: bool = typer.Option(False, "--deleted", help="Include soft-deleted subjects"),
    output: str = typer.Option("table", "--output", "-O", help="Output format: table, json"),
    org: Optional[str] = typer.Option(None, "--org", "-o"),
    cluster: Optional[str] = typer.Option(None, "--cluster", "-c"),
) -> None:
    """List all subjects in Schema Registry."""
    factory = _get_factory(org, cluster)
    registry = _get_registry(factory)

    try:
        subjects = registry.list_subjects(deleted=deleted)
    except SchemaRegistryError as e:
        error(f"Failed to list subjects: {e}")
        raise typer.Exit(1)

    if filter:
        subjects = [s for s in subjects if filter.lower() in s.lower()]

    if output == "json":
        console.print_json(data=subjects)
        return

    if not subjects:
        info("No subjects found.")
        return

    title = f"Subjects ({factory.context_name})"
    table = Table(title=title)
    table.add_column("#", justify="right", style="dim")
    table.add_column("Subject", style="bold")

    for i, subject in enumerate(sorted(subjects), 1):
        table.add_row(str(i), subject)

    console.print(table)
    console.print(f"  {len(subjects)} subject(s)", style="dim")


@app.command("get")
def schema_get(
    subject: Optional[str] = typer.Argument(None, help="Subject name"),
    version: str = typer.Option("latest", "--version", "-V", help="Schema version (number or 'latest')"),
    output: str = typer.Option("table", "--output", "-O", help="Output format: table, json"),
    org: Optional[str] = typer.Option(None, "--org", "-o"),
    cluster: Optional[str] = typer.Option(None, "--cluster", "-c"),
) -> None:
    """Get schema for a subject."""
    factory = _get_factory(org, cluster)
    registry = _get_registry(factory)

    if subject is None:
        subject = _select_subject(registry)

    _record(f"kafka schema get {subject} --version {version}")

    try:
        result = registry.get_schema(subject, version)
    except SchemaRegistryError as e:
        error(f"Failed to get schema: {e}")
        raise typer.Exit(1)

    if output == "json":
        console.print_json(data=result)
        return

    print_header(f"Schema: {subject} (v{result.get('version', version)})")
    print_detail("Subject", subject)
    print_detail("Version", str(result.get("version", "?")))
    print_detail("ID", str(result.get("id", "?")))
    print_detail("Type", result.get("schemaType", "AVRO"))

    # Pretty-print schema
    schema_str = result.get("schema", "")
    try:
        parsed = json.loads(schema_str)
        formatted = json.dumps(parsed, indent=2)
    except (json.JSONDecodeError, TypeError):
        formatted = schema_str

    console.print()
    console.print(Syntax(formatted, "json", theme="monokai", line_numbers=True))


@app.command("versions")
def schema_versions(
    subject: Optional[str] = typer.Argument(None, help="Subject name"),
    output: str = typer.Option("table", "--output", "-O", help="Output format: table, json"),
    org: Optional[str] = typer.Option(None, "--org", "-o"),
    cluster: Optional[str] = typer.Option(None, "--cluster", "-c"),
) -> None:
    """List all versions for a subject."""
    factory = _get_factory(org, cluster)
    registry = _get_registry(factory)

    if subject is None:
        subject = _select_subject(registry)

    _record(f"kafka schema versions {subject}")

    try:
        versions = registry.get_versions(subject)
    except SchemaRegistryError as e:
        error(f"Failed to get versions: {e}")
        raise typer.Exit(1)

    if output == "json":
        console.print_json(data=versions)
        return

    print_header(f"Versions: {subject}")

    table = Table()
    table.add_column("Version", justify="right")
    table.add_column("Schema ID", justify="right")

    for v in versions:
        try:
            schema = registry.get_schema(subject, v)
            table.add_row(str(v), str(schema.get("id", "?")))
        except SchemaRegistryError:
            table.add_row(str(v), "?")

    console.print(table)
    console.print(f"  {len(versions)} version(s)", style="dim")


@app.command("delete")
def schema_delete(
    subject: Optional[str] = typer.Argument(None, help="Subject name"),
    permanent: bool = typer.Option(False, "--permanent", help="Hard delete (permanent)"),
    version: Optional[str] = typer.Option(None, "--version", "-V", help="Delete specific version"),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation"),
    org: Optional[str] = typer.Option(None, "--org", "-o"),
    cluster: Optional[str] = typer.Option(None, "--cluster", "-c"),
) -> None:
    """Delete a subject or a specific version."""
    from kafka_cli.ui.prompts import confirm as prompt_confirm

    factory = _get_factory(org, cluster)
    registry = _get_registry(factory)

    if subject is None:
        subject = _select_subject(registry)

    cmd = f"kafka schema delete {subject}"
    if permanent:
        cmd += " --permanent"
    if version:
        cmd += f" --version {version}"
    _record(cmd)

    delete_type = "permanently delete" if permanent else "soft-delete"
    if version:
        target = f"version {version} of subject '{subject}'"
    else:
        target = f"subject '{subject}'"

    if not yes:
        warning(f"This will {delete_type} {target}!")
        if not prompt_confirm(f"Delete {target}?", default=False):
            raise typer.Exit(0)

    try:
        if version:
            registry.delete_version(subject, version, permanent=permanent)
            success(f"Deleted version {version} of '{subject}'")
        else:
            registry.delete_subject(subject, permanent=permanent)
            success(f"Deleted subject '{subject}'" + (" (permanent)" if permanent else ""))
    except SchemaRegistryError as e:
        error(f"Failed to delete: {e}")
        raise typer.Exit(1)


@app.command("test")
def schema_test(
    subject: Optional[str] = typer.Argument(None, help="Subject name"),
    file: Path = typer.Option(..., "--file", "-f", help="Path to schema file (JSON)"),
    version: str = typer.Option("latest", "--version", "-V", help="Version to test against"),
    org: Optional[str] = typer.Option(None, "--org", "-o"),
    cluster: Optional[str] = typer.Option(None, "--cluster", "-c"),
) -> None:
    """Test schema compatibility against a subject."""
    factory = _get_factory(org, cluster)
    registry = _get_registry(factory)

    if subject is None:
        subject = _select_subject(registry)

    _record(f"kafka schema test {subject} --file {file} --version {version}")

    if not file.exists():
        error(f"File not found: {file}")
        raise typer.Exit(5)

    schema_str = file.read_text()
    # Validate it's valid JSON
    try:
        json.loads(schema_str)
    except json.JSONDecodeError as e:
        error(f"Invalid JSON in schema file: {e}")
        raise typer.Exit(6)

    try:
        result = registry.test_compatibility(subject, schema_str, version=version)
    except SchemaRegistryError as e:
        error(f"Compatibility test failed: {e}")
        raise typer.Exit(1)

    is_compatible = result.get("is_compatible", False)
    if is_compatible:
        success(f"Schema is compatible with '{subject}' (version: {version})")
    else:
        error(f"Schema is NOT compatible with '{subject}' (version: {version})")
        messages = result.get("messages", [])
        if messages:
            for msg in messages:
                console.print(f"  - {msg}", style="dim")
        raise typer.Exit(1)


@app.command("config")
def schema_config(
    subject: Optional[str] = typer.Option(None, "--subject", "-s", help="Subject (omit for global)"),
    level: Optional[str] = typer.Option(
        None,
        "--level",
        "-l",
        help="Set compatibility level: BACKWARD, FORWARD, FULL, NONE, etc.",
    ),
    org: Optional[str] = typer.Option(None, "--org", "-o"),
    cluster: Optional[str] = typer.Option(None, "--cluster", "-c"),
) -> None:
    """Get or set Schema Registry compatibility level."""
    factory = _get_factory(org, cluster)
    registry = _get_registry(factory)

    cmd = "kafka schema config"
    if subject:
        cmd += f" --subject {subject}"
    if level:
        cmd += f" --level {level}"
    _record(cmd)

    try:
        if level:
            # Set compatibility level
            result = registry.set_config(level, subject=subject)
            target = f"subject '{subject}'" if subject else "global"
            success(f"Compatibility level set to '{result.get('compatibility', level)}' ({target})")
        else:
            # Get compatibility level
            result = registry.get_config(subject=subject)
            target = f"Subject: {subject}" if subject else "Global"
            print_header(f"Compatibility Config ({target})")
            print_detail("Level", result.get("compatibilityLevel", "?"))
    except SchemaRegistryError as e:
        error(f"Failed to get/set config: {e}")
        raise typer.Exit(1)
