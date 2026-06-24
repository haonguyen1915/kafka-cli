"""kafka consume — Read messages from topics."""

from __future__ import annotations

import json
import os
from typing import TYPE_CHECKING

import typer
from kafka_cli.core.client import KafkaClientFactory
from kafka_cli.core.context import ConfigurationError
from kafka_cli.ui import console, error, info

if TYPE_CHECKING:
    from kafka_cli.models.message import ConsumedMessage

def _use_avro_default() -> bool:
    """Check KAFKA_USE_AVRO env var."""
    val = os.environ.get("KAFKA_USE_AVRO", "").lower()
    return val in ("1", "true", "yes")


def _get_factory(org: str | None, cluster: str | None) -> KafkaClientFactory:
    try:
        return KafkaClientFactory(org_override=org, cluster_override=cluster)
    except ConfigurationError as e:
        error(str(e))
        raise typer.Exit(2)


def _select_topic(factory: KafkaClientFactory) -> str:
    """Interactively select a topic from the cluster (fuzzy autocomplete)."""
    from kafka_cli.core.admin_client import KafkaAdminService
    from kafka_cli.ui.prompts import fuzzy_select

    admin = KafkaAdminService(factory)
    topics = admin.list_topics()
    if not topics:
        info("No topics found.")
        raise typer.Exit(0)

    choices = [f"{t.name}  ({t.partitions}P, RF={t.replication_factor})" for t in topics]
    info("Type to search, tab to complete")
    selected = fuzzy_select("Select topic:", choices)
    if selected is None:
        raise typer.Exit(0)
    return selected.split("  ")[0]


def _optional_int(message: str) -> int | None:
    """Prompt for an optional positive integer; blank returns None."""
    from kafka_cli.ui.prompts import text_input

    while True:
        raw = text_input(message, default="")
        if raw is None:
            return None
        raw = raw.strip()
        if not raw:
            return None
        if raw.isdigit() and int(raw) > 0:
            return int(raw)
        error("Enter a positive number, or leave blank.")


def _interactive_options(factory: KafkaClientFactory, topic: str | None) -> dict | None:
    """Walk the user through every consume option. Returns None if cancelled."""
    from kafka_cli.ui.prompts import confirm, select_from_list, text_input

    if topic is None:
        topic = _select_topic(factory)

    tail_choice = "Tail — last N messages per partition (default)"
    beginning_choice = "From beginning — every message"
    latest_choice = "Latest — only new messages"
    follow_choice = "Follow — live tail, like tail -f"
    mode = select_from_list(
        "Read mode:",
        [tail_choice, beginning_choice, latest_choice, follow_choice],
    )
    if mode is None:
        return None

    from_beginning = latest = follow = False
    tail: int | None = None
    if mode == beginning_choice:
        from_beginning = True
    elif mode == latest_choice:
        latest = True
    elif mode == follow_choice:
        latest = True
        follow = True
    else:
        tail = _optional_int("Messages per partition [100]:") or 100

    limit = _optional_int("Cap total messages (blank = no cap):")

    timeout_val = _optional_int("Poll timeout in seconds [5]:") or 5

    output = select_from_list("Output format:", ["table", "json", "raw"]) or "table"

    group_raw = text_input("Consumer group ID (blank = temporary):", default="")
    group_id = group_raw.strip() if group_raw and group_raw.strip() else None

    dump_raw = text_input("Dump to file (blank = none):", default="")
    dump = dump_raw.strip() if dump_raw and dump_raw.strip() else None

    use_avro = bool(confirm("Deserialize values as Avro (Schema Registry)?", default=False))

    return {
        "topic": topic,
        "group_id": group_id,
        "tail": tail,
        "from_beginning": from_beginning,
        "latest": latest,
        "limit": limit,
        "timeout": timeout_val,
        "follow": follow,
        "output": output,
        "dump": dump,
        "use_avro": use_avro,
    }


def consume_command(
    topic: str | None = typer.Argument(None, help="Topic to consume from"),
    interactive: bool = typer.Option(
        False, "--interactive", "-i", help="Prompt for every option interactively"
    ),
    group_id: str | None = typer.Option(None, "--group", "-g", help="Consumer group ID"),
    tail: int | None = typer.Option(
        None,
        "--tail",
        "-n",
        help="Messages to read back per partition (default 100, the default mode)",
    ),
    from_beginning: bool = typer.Option(
        False,
        "--from-beginning",
        "-b",
        help="Read every message from the earliest offset",
    ),
    latest: bool = typer.Option(
        False,
        "--latest",
        help="Only read new messages produced from now on (old tail -f behavior)",
    ),
    limit: int | None = typer.Option(
        None, "--limit", "-l", help="Hard cap on total messages (any mode)"
    ),
    timeout: int = typer.Option(5, "--timeout", "-t", help="Poll timeout in seconds"),
    follow: bool = typer.Option(False, "--follow", "-f", help="Keep consuming (like tail -f)"),
    output: str = typer.Option("table", "--output", "-O", help="Output format: table, json, raw"),
    dump: str | None = typer.Option(
        None, "--dump", "-d", help="Write consumed messages to a file as a JSON array"
    ),
    use_avro: bool = typer.Option(
        False,
        "--use-avro",
        help="Deserialize values as Avro (Schema Registry)",
    ),
    org: str | None = typer.Option(None, "--org", "-o"),
    cluster: str | None = typer.Option(None, "--cluster", "-c"),
) -> None:
    """Consume messages from a topic."""
    from kafka_cli.core.consumer import ConsumerService

    factory = _get_factory(org, cluster)

    # Resolve avro flag: CLI flag overrides env var
    avro_enabled = use_avro or _use_avro_default()

    if interactive:
        opts = _interactive_options(factory, topic)
        if opts is None:
            raise typer.Exit(0)  # cancelled
        topic = opts["topic"]
        group_id = opts["group_id"]
        tail = opts["tail"]
        from_beginning = opts["from_beginning"]
        latest = opts["latest"]
        limit = opts["limit"]
        timeout = opts["timeout"]
        follow = opts["follow"]
        output = opts["output"]
        dump = opts["dump"]
        avro_enabled = opts["use_avro"] or avro_enabled
    elif topic is None:
        topic = _select_topic(factory)

    if from_beginning and latest:
        error("Use only one of --from-beginning or --latest")
        raise typer.Exit(2)

    # Record resolved command
    cmd = f"kafka consume {topic}"
    if group_id:
        cmd += f" --group {group_id}"
    if from_beginning:
        cmd += " --from-beginning"
    if latest:
        cmd += " --latest"
    if tail is not None:
        cmd += f" --tail {tail}"
    if limit is not None:
        cmd += f" --limit {limit}"
    if follow:
        cmd += " --follow"
    if dump:
        cmd += f" --dump {dump}"
    if avro_enabled:
        cmd += " --use-avro"
    try:
        from kafka_cli.core.history import replace_last_command

        replace_last_command(cmd)
    except Exception:
        pass

    # Set up Avro deserializer if requested
    avro_deserializer = None
    if avro_enabled:
        try:
            from kafka_cli.serializers.avro import AvroSerializer
        except ImportError:
            error(
                "fastavro is required for Avro deserialization.\n"
                "  Install it with: pip install 'kafka-cli[avro]' or pip install fastavro"
            )
            raise typer.Exit(1)

        try:
            registry = factory.create_schema_registry_client()
            avro_deserializer = AvroSerializer(schema_registry_client=registry)
        except Exception as e:
            error(f"Failed to initialize Avro deserializer: {e}")
            raise typer.Exit(1)

    # Resolve mode. Tail is the default; grouped display buffers a bounded result set
    # and prints it gathered by partition (only safe when not following).
    use_tail = not from_beginning and not latest
    grouped = use_tail and not follow

    try:
        consumer = ConsumerService(factory, group_id=group_id)

        label = f"Consuming from [bold]{topic}[/bold]"
        if from_beginning:
            label += " (from beginning)"
        elif latest:
            label += " (new messages only)"
        else:
            label += f" (last {tail or 100}/partition)"
        if avro_enabled:
            label += " [dim](avro)[/dim]"
        info(label)
        if follow:
            info("Following... Press Ctrl+C to stop.")
        console.print()

        # Accumulate dumped records; written out as a single JSON array at the end.
        dumped: list[dict] = []

        def _decode(msg: ConsumedMessage) -> ConsumedMessage:
            if avro_deserializer and msg.value is not None:
                try:
                    raw_bytes = msg.value.encode("latin-1")
                    decoded = avro_deserializer.deserialize(raw_bytes)
                    return msg.model_copy(update={"value": json.dumps(decoded, default=str)})
                except Exception:
                    pass  # Fall through to raw display
            return msg

        count = 0
        # partition -> messages (offset-ascending), used only in grouped mode
        buckets: dict[int, list[ConsumedMessage]] = {}

        try:
            for msg in consumer.consume(
                topic=topic,
                from_beginning=from_beginning,
                latest=latest,
                tail=tail,
                limit=limit,
                timeout=timeout,
                follow=follow,
                raw_values=avro_enabled,
            ):
                msg = _decode(msg)
                count += 1

                if grouped:
                    buckets.setdefault(msg.partition, []).append(msg)
                else:
                    _emit_message(msg, count, output)
                    if dump:
                        dumped.append(msg.model_dump(mode="json"))

        except KeyboardInterrupt:
            if dump:
                _write_dump(dump, dumped)
            console.print()
            info(f"Stopped. Consumed {count} message(s).")
            if dump:
                info(f"Dumped {len(dumped)} message(s) to {dump}")
            return

        # Grouped mode: emit gathered by partition (offsets already ascending).
        if grouped:
            idx = 0
            for partition in sorted(buckets):
                msgs = buckets[partition]
                if output == "table":
                    console.print(
                        f"[bold]Partition {partition}[/bold] [dim]({len(msgs)} msg)[/dim]"
                    )
                for msg in msgs:
                    idx += 1
                    _emit_message(msg, idx, output)
                    if dump:
                        dumped.append(msg.model_dump(mode="json"))
                if output == "table":
                    console.print()

        if dump:
            _write_dump(dump, dumped)

        if count == 0:
            info("No messages found.")
        else:
            console.print()
            info(f"Consumed {count} message(s).")
            if dump:
                info(f"Dumped {count} message(s) to {dump}")

    except Exception as e:
        error(f"Failed to consume: {e}")
        raise typer.Exit(1)


def _maybe_parse_json(value: object) -> object:
    """If value is a string holding a JSON object/array, return the parsed form."""
    if isinstance(value, str):
        stripped = value.strip()
        if stripped[:1] in ("{", "["):
            try:
                return json.loads(stripped)
            except ValueError:
                pass
    return value


def _write_dump(path: str, records: list[dict]) -> None:
    """Write consumed messages to a file as a single JSON array.

    JSON-string ``value`` fields are parsed into nested objects so the dump stays
    readable instead of containing escaped JSON strings.
    """
    for rec in records:
        if "value" in rec:
            rec["value"] = _maybe_parse_json(rec["value"])
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(records, fh, ensure_ascii=False, indent=2, default=str)
        fh.write("\n")


def _emit_message(msg: ConsumedMessage, index: int, output: str) -> None:
    """Render a single message to the console in the requested format."""
    if output == "json":
        console.print_json(data=msg.model_dump(mode="json"))
    elif output == "raw":
        if msg.key:
            console.print(f"[dim]{msg.key}:[/dim] {msg.value or ''}")
        else:
            console.print(msg.value or "")
    else:
        _print_message_inline(msg, index)


def _print_message_inline(msg: ConsumedMessage, index: int) -> None:
    """Print a single message in compact table format."""
    key_str = f"[cyan]{msg.key}[/cyan]" if msg.key else "[dim]null[/dim]"
    ts_str = ""
    if msg.timestamp:
        ts_str = f" [dim]{msg.timestamp.strftime('%H:%M:%S')}[/dim]"

    # Truncate value for display
    value = msg.value or ""
    if len(value) > 120:
        value = value[:117] + "..."

    console.print(
        f"  [dim]#{index}[/dim] P{msg.partition}@{msg.offset}{ts_str} key={key_str} | {value}"
    )
