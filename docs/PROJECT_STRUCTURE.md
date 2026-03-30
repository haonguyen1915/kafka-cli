# Project Structure

## Overview

`kafka-cli` is a Python CLI tool for managing Apache Kafka clusters, built with Typer + Rich + Pydantic + confluent-kafka-python. Architecture mirrors [litellm-util](https://github.com/example/litellm-util).

## Directory Layout

```
kafka-cli/
├── pyproject.toml
├── README.md
├── LICENSE
├── Makefile
├── .gitignore
│
├── docs/
│   ├── PROJECT_STRUCTURE.md        # This file
│   ├── COMMAND_REFERENCE.md        # Full command reference
│   ├── CONFIGURATION.md            # Config file & multi-cluster setup
│   ├── AUTHENTICATION.md           # Auth mechanisms guide
│   ├── SCHEMA_REGISTRY.md          # Schema Registry integration
│   └── EXAMPLES.md                 # Real-world usage examples
│
├── src/
│   └── kafka_cli/
│       ├── __init__.py             # __version__ = "0.1.0"
│       ├── __main__.py             # python -m kafka_cli
│       ├── main.py                 # Typer app entry point
│       │
│       ├── commands/               # One module per resource
│       │   ├── __init__.py
│       │   ├── init.py             # kafka init
│       │   ├── config.py           # kafka config [list|use|current|delete|test]
│       │   ├── cluster.py          # kafka cluster [info|health|brokers|topics-summary]
│       │   ├── topic.py            # kafka topic [list|create|delete|describe|alter]
│       │   ├── group.py            # kafka group [list|describe|delete|reset-offsets]
│       │   ├── produce.py          # kafka produce
│       │   ├── consume.py          # kafka consume
│       │   ├── schema.py           # kafka schema [list|get|create|delete|test|versions|config]
│       │   ├── acl.py              # kafka acl [list|create|delete]
│       │   └── history.py          # kafka history
│       │
│       ├── core/                   # Core business logic
│       │   ├── __init__.py
│       │   ├── config.py           # Config load/save (~/.kafka-cli/)
│       │   ├── context.py          # Current org/cluster context resolution
│       │   ├── client.py           # KafkaClientFactory (confluent-kafka wrapper)
│       │   ├── admin_client.py     # AdminClient operations (topic, group, ACL)
│       │   ├── producer.py         # Producer wrapper with serialization
│       │   ├── consumer.py         # Consumer wrapper with deserialization
│       │   ├── schema_client.py    # Schema Registry HTTP client (httpx)
│       │   └── history.py          # Command history (~/.kafka-cli/history.jsonl)
│       │
│       ├── models/                 # Pydantic schemas
│       │   ├── __init__.py
│       │   ├── config.py           # Config, Organization, Cluster, AuthConfig
│       │   ├── topic.py            # TopicInfo, TopicDetail, PartitionInfo
│       │   ├── group.py            # ConsumerGroupInfo, MemberInfo, PartitionOffset
│       │   ├── message.py          # ProduceMessage, ConsumedMessage, DeliveryReport
│       │   ├── schema.py           # SchemaInfo, SchemaVersion, CompatibilityResult
│       │   ├── acl.py              # AclBinding, AclFilter
│       │   └── cluster.py          # BrokerInfo, ClusterMetadata
│       │
│       ├── serializers/            # Message serialization/deserialization
│       │   ├── __init__.py
│       │   ├── base.py             # BaseSerializer abstract class
│       │   ├── string.py           # StringSerializer
│       │   ├── json.py             # JSONSerializer
│       │   ├── avro.py             # AvroSerializer (with Schema Registry)
│       │   ├── protobuf.py         # ProtobufSerializer
│       │   └── json_schema.py      # JSON Schema serializer
│       │
│       ├── ui/                     # UI components (Rich + Questionary)
│       │   ├── __init__.py
│       │   ├── console.py          # Rich console, theme, helper functions
│       │   ├── prompts.py          # Questionary wrappers (select, confirm, text)
│       │   └── tables.py           # Rich table builders per resource type
│       │
│       └── utils/                  # Utilities
│           ├── __init__.py
│           ├── validators.py       # Input validators (bootstrap_servers, topic name)
│           ├── clipboard.py        # Copy to clipboard
│           └── formatters.py       # Byte/timestamp/duration formatting
│
└── tests/
    ├── __init__.py
    ├── conftest.py
    ├── test_commands/
    │   ├── test_init.py
    │   ├── test_config.py
    │   ├── test_topic.py
    │   ├── test_group.py
    │   └── ...
    ├── test_core/
    │   ├── test_config.py
    │   ├── test_client.py
    │   ├── test_admin_client.py
    │   └── test_schema_client.py
    └── test_models/
        ├── test_topic.py
        └── test_config.py
```

## Module Responsibilities

### `commands/` — CLI Command Handlers

Each module registers a `typer.Typer()` app (or a direct command function) and handles:
- Argument/flag parsing via Typer decorators
- Interactive prompts when flags are omitted
- Error handling with appropriate exit codes
- Output formatting (table/json)

### `core/` — Business Logic

| Module | Responsibility |
|--------|---------------|
| `config.py` | Load/save `~/.kafka-cli/config.yaml`, ensure config directory |
| `context.py` | Resolve current org/cluster with `--org`/`--cluster` overrides |
| `client.py` | `KafkaClientFactory` — builds librdkafka config from context, creates AdminClient/Producer/Consumer |
| `admin_client.py` | `KafkaAdminService` — topic CRUD, consumer group ops, ACL management |
| `producer.py` | `ProducerService` — send messages with serialization & delivery reports |
| `consumer.py` | `ConsumerService` — consume messages with deserialization & streaming display |
| `schema_client.py` | `SchemaRegistryClient` — HTTP client for Schema Registry REST API |
| `history.py` | Record/retrieve command history from `~/.kafka-cli/history.jsonl` |

### `models/` — Pydantic Schemas

Type-safe data models with validation for all domain objects: config, topics, consumer groups, messages, schemas, ACLs, cluster metadata.

### `serializers/` — Message Serialization

Pluggable serializer system for produce/consume operations. Supports string, JSON, Avro (with Schema Registry), Protobuf, and JSON Schema formats.

### `ui/` — User Interface

| Module | Responsibility |
|--------|---------------|
| `console.py` | Rich console instance, themed output helpers (`success`, `error`, `warning`, `info`) |
| `prompts.py` | Questionary wrappers for interactive selection, text input, confirmation |
| `tables.py` | Rich table builders for each resource type (topics, groups, brokers, messages, etc.) |

### `utils/` — Shared Utilities

Validators, clipboard integration, byte/timestamp formatting helpers.

## Dependencies

```toml
[tool.poetry.dependencies]
python = "^3.10"
typer = ">=0.12.0"           # CLI framework
rich = "^13.7.0"             # Pretty terminal output
questionary = "^2.0.1"       # Interactive prompts
confluent-kafka = "^2.3.0"   # Kafka client (librdkafka)
httpx = "^0.27.0"            # Schema Registry HTTP client
pydantic = "^2.6.0"          # Data validation
pyyaml = "^6.0.1"            # Config file parsing
pyperclip = "^1.8.2"         # Clipboard support

[tool.poetry.extras]
avro = ["fastavro"]           # Avro serialization
protobuf = ["protobuf"]       # Protobuf serialization
all = ["fastavro", "protobuf"]
```

## Design Patterns

| Pattern | Where | Purpose |
|---------|-------|---------|
| **Command** | `commands/*.py` | Encapsulate CLI actions |
| **Factory** | `core/client.py` | Create Kafka clients from context |
| **Strategy** | `serializers/` | Pluggable serialization formats |
| **Registry** | `serializers/__init__.py` | Serializer lookup by format name |
| **Decorator** | Typer `@app.command` | Declarative command registration |
| **Context Override** | `--org`, `--cluster` flags | Temporary config switching |

## Exit Codes

| Code | Meaning |
|------|---------|
| 0 | Success |
| 1 | General error / operation failed |
| 2 | Configuration error (no config, invalid context) |
| 3 | Connection error (broker unreachable) |
| 4 | Authentication error |
| 5 | Resource not found (topic, group, schema) |
| 6 | Validation error (invalid input) |
| 130 | User interrupt (Ctrl+C) |