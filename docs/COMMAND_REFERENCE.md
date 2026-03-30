# Command Reference

## Global Flags

These flags are available on all commands that connect to a Kafka cluster:

| Flag | Short | Description |
|------|-------|-------------|
| `--org` | `-o` | Override organization (temporary, does not change default) |
| `--cluster` | `-c` | Override cluster (temporary, does not change default) |
| `--output` | `-O` | Output format: `table` (default), `json` |

---

## `kafka init`

Interactive setup wizard. Creates or extends `~/.kafka-cli/config.yaml`.

```bash
kafka init
```

**First run** prompts:
1. Organization ID (slug)
2. Organization Name
3. Cluster name (suggests: dev, staging, prod)
4. Bootstrap servers
5. Authentication mechanism
6. Schema Registry URL (optional)
7. Test connection
8. Set as default

**Subsequent runs**: choose to add a cluster to an existing org or create a new org.

---

## `kafka config`

Manage configurations and switch between clusters.

### `kafka config list`

List all organizations and clusters.

```bash
kafka config list
```

```
                    Kafka CLI Configuration
┏━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┓
┃ Organization ┃ Cluster             ┃ Auth      ┃ Bootstrap Servers                  ┃
┡━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┩
│ acme-corp    │ dev (active)        │ none      │ localhost:9092                     │
│ acme-corp    │ staging             │ SASL/PLAIN│ kafka-stg-1:9092,kafka-stg-2:9092 │
│ acme-corp    │ prod                │ SCRAM-256 │ kafka-prod-1:9092,...              │
└──────────────┴─────────────────────┴───────────┴────────────────────────────────────┘
```

### `kafka config use`

Switch active cluster.

```bash
kafka config use                       # Interactive
kafka config use acme-corp prod        # Direct
```

### `kafka config current`

Show current active configuration.

```bash
kafka config current
```

```
Current Context
  Organization: acme-corp (Acme Corporation)
  Cluster:      dev
  Bootstrap:    localhost:9092
  Auth:         none
  Schema Reg:   http://localhost:8081
```

### `kafka config delete`

Remove a cluster configuration.

```bash
kafka config delete acme-corp staging
kafka config delete acme-corp staging --yes    # Skip confirmation
```

### `kafka config test`

Test connection to the current or specified cluster.

```bash
kafka config test
kafka config test --org acme-corp --cluster prod
```

```
✓ Connected to kafka-prod-1:9092 (3 brokers, 42 topics)
```

---

## `kafka cluster`

Cluster information and health monitoring.

### `kafka cluster info`

Show cluster metadata.

```bash
kafka cluster info
kafka cluster info --output json
```

```
Cluster Info (acme-corp/dev)
  Cluster ID:   abc123-def456
  Controller:   Broker 1 (localhost:9092)
  Brokers:      3
  Topics:       42
  Partitions:   128
```

### `kafka cluster health`

Check broker health.

```bash
kafka cluster health
```

```
                Cluster Health (acme-corp/dev)
┏━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━┳━━━━━━━━━━━━┓
┃ Broker ID ┃ Host                 ┃ Port  ┃ Status     ┃
┡━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━╇━━━━━━━━━━━━┩
│ 1         │ kafka-1.example.com  │ 9092  │ ✓ UP       │
│ 2         │ kafka-2.example.com  │ 9092  │ ✓ UP       │
│ 3         │ kafka-3.example.com  │ 9092  │ ✗ DOWN     │
└───────────┴──────────────────────┴───────┴────────────┘
```

### `kafka cluster brokers`

List all brokers with details.

```bash
kafka cluster brokers
kafka cluster brokers --output json
```

```
                    Brokers (acme-corp/dev)
┏━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━┳━━━━━━━━━━━━━┓
┃ Broker ID ┃ Host                 ┃ Port  ┃ Rack        ┃
┡━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━╇━━━━━━━━━━━━━┩
│ 1         │ kafka-1.example.com  │ 9092  │ us-east-1a  │
│ 2         │ kafka-2.example.com  │ 9092  │ us-east-1b  │
│ 3         │ kafka-3.example.com  │ 9092  │ us-east-1c  │
└───────────┴──────────────────────┴───────┴─────────────┘
```

### `kafka cluster topics-summary`

Overview of topic and partition statistics.

```bash
kafka cluster topics-summary
```

```
Cluster Topics Summary (acme-corp/dev)
  Total Topics:          42
  Total Partitions:      128
  Under-replicated:      2
  Offline Partitions:    0
```

---

## `kafka topic`

Full topic management.

### `kafka topic list`

```bash
kafka topic list
kafka topic list --filter "order*"           # Glob filter
kafka topic list --internal                  # Include __consumer_offsets, etc.
kafka topic list --output json
```

```
                        Topics (acme-corp/dev)
┏━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━┳━━━━━━━━━━━┓
┃ #  ┃ Topic                    ┃ Partitions  ┃ Replication    ┃ Internal  ┃
┡━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━╇━━━━━━━━━━━┩
│ 1  │ orders                   │ 6           │ 3              │ No        │
│ 2  │ orders.dlq               │ 1           │ 3              │ No        │
│ 3  │ users                    │ 3           │ 3              │ No        │
│ 4  │ payments                 │ 12          │ 3              │ No        │
│ 5  │ notifications            │ 6           │ 3              │ No        │
└────┴──────────────────────────┴─────────────┴────────────────┴───────────┘
  5 topics (128 partitions total)
```

### `kafka topic create`

```bash
# Interactive
kafka topic create

# Non-interactive
kafka topic create my-topic --partitions 6 --replication 3

# With topic configs
kafka topic create my-topic -p 6 -r 3 \
  --config retention.ms=604800000 \
  --config cleanup.policy=compact

# Shorthand for compacted topic
kafka topic create my-topic -p 6 -r 3 --compact

# Shorthand for retention
kafka topic create my-topic -p 6 -r 3 --retention 7d

# Skip confirmation
kafka topic create my-topic -p 6 -r 3 --yes
```

| Flag | Short | Description |
|------|-------|-------------|
| `TOPIC_NAME` | | Topic name (positional, optional for interactive) |
| `--partitions` | `-p` | Number of partitions (default: cluster default) |
| `--replication` | `-r` | Replication factor (default: cluster default) |
| `--config` | | Topic config `KEY=VALUE` (repeatable) |
| `--compact` | | Set `cleanup.policy=compact` |
| `--retention` | | Retention period shorthand: `1h`, `1d`, `7d`, `30d`, `forever` |
| `--yes` | `-y` | Skip confirmation |

### `kafka topic describe`

```bash
kafka topic describe orders
kafka topic describe orders --output json
```

```
Topic: orders (acme-corp/dev)
  Partitions:         6
  Replication Factor: 3
  Internal:           No

  Partitions:
  ┏━━━━━━━━━━━┳━━━━━━━━┳━━━━━━━━━━━━━┳━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━┓
  ┃ Partition ┃ Leader ┃ Replicas    ┃ ISR         ┃ Earliest Offset ┃ Latest Offset  ┃
  ┡━━━━━━━━━━━╇━━━━━━━━╇━━━━━━━━━━━━━╇━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━┩
  │ 0         │ 1      │ [1, 2, 3]   │ [1, 2, 3]   │ 0               │ 15,234         │
  │ 1         │ 2      │ [2, 3, 1]   │ [2, 3, 1]   │ 0               │ 14,891         │
  │ 2         │ 3      │ [3, 1, 2]   │ [3, 1, 2]   │ 0               │ 15,102         │
  │ 3         │ 1      │ [1, 3, 2]   │ [1, 3, 2]   │ 0               │ 14,567         │
  │ 4         │ 2      │ [2, 1, 3]   │ [2, 1, 3]   │ 0               │ 15,890         │
  │ 5         │ 3      │ [3, 2, 1]   │ [3, 2, 1]   │ 0               │ 14,200         │
  └───────────┴────────┴─────────────┴─────────────┴─────────────────┴────────────────┘

  Config Overrides:
  ┏━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┓
  ┃ Config                       ┃ Value           ┃ Source        ┃
  ┡━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━┩
  │ retention.ms                 │ 604800000 (7d)  │ TOPIC_CONFIG  │
  │ cleanup.policy               │ delete          │ DEFAULT       │
  │ min.insync.replicas          │ 2               │ TOPIC_CONFIG  │
  └──────────────────────────────┴─────────────────┴───────────────┘
```

### `kafka topic delete`

```bash
kafka topic delete orders
kafka topic delete orders --yes      # Skip confirmation
```

### `kafka topic alter`

```bash
# Change topic configs
kafka topic alter orders --config retention.ms=2592000000
kafka topic alter orders --config retention.ms=2592000000 --config max.message.bytes=10485760

# Add partitions (increase only, cannot decrease)
kafka topic alter orders --partitions 12
```

| Flag | Short | Description |
|------|-------|-------------|
| `TOPIC_NAME` | | Topic name (positional, required) |
| `--config` | | Config `KEY=VALUE` to set (repeatable) |
| `--partitions` | `-p` | New partition count (must be > current) |

### `kafka topic consume-offsets`

Show all consumer groups reading a topic and their offset lag.

```bash
kafka topic consume-offsets orders
```

```
                Consumer Offsets: orders
┏━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━┳━━━━━━━━━━━┓
┃ Consumer Group        ┃ State     ┃ Current Offset┃ End Offset  ┃ Total Lag ┃
┡━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━╇━━━━━━━━━━━┩
│ order-processor       │ Stable    │ 89,234        │ 89,884      │ 650       │
│ analytics-consumer    │ Stable    │ 85,100        │ 89,884      │ 4,784     │
│ backup-consumer       │ Empty     │ 70,000        │ 89,884      │ 19,884    │
└───────────────────────┴───────────┴───────────────┴─────────────┴───────────┘
```

---

## `kafka group`

Consumer group management.

### `kafka group list`

```bash
kafka group list
kafka group list --state stable              # Filter by state
kafka group list --output json
```

```
                    Consumer Groups (acme-corp/dev)
┏━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━┳━━━━━━━━━┳━━━━━━━━━━━━━━┳━━━━━━━━━━━┓
┃ #  ┃ Group ID                ┃ State     ┃ Members ┃ Protocol     ┃ Total Lag ┃
┡━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━╇━━━━━━━━━╇━━━━━━━━━━━━━━╇━━━━━━━━━━━┩
│ 1  │ order-processor         │ Stable    │ 3       │ range        │ 650       │
│ 2  │ analytics-consumer      │ Stable    │ 2       │ roundrobin   │ 4,784     │
│ 3  │ backup-consumer         │ Empty     │ 0       │ range        │ 19,884    │
│ 4  │ notification-sender     │ Stable    │ 1       │ range        │ 12        │
└────┴─────────────────────────┴───────────┴─────────┴──────────────┴───────────┘
```

**States**: `stable`, `empty`, `dead`, `preparing_rebalance`, `completing_rebalance`

### `kafka group describe`

```bash
kafka group describe order-processor
kafka group describe order-processor --output json
```

```
Consumer Group: order-processor (acme-corp/dev)
  State:       Stable
  Protocol:    range
  Coordinator: Broker 1 (kafka-1:9092)
  Members:     3
  Total Lag:   650

  Members:
  ┏━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━┓
  ┃ Client ID                ┃ Host                   ┃ Assignments          ┃
  ┡━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━┩
  │ order-processor-1        │ 10.0.1.10              │ orders[0,1]          │
  │ order-processor-2        │ 10.0.1.11              │ orders[2,3]          │
  │ order-processor-3        │ 10.0.1.12              │ orders[4,5]          │
  └──────────────────────────┴────────────────────────┴──────────────────────┘

  Offsets:
  ┏━━━━━━━━━━━┳━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━┳━━━━━━━┓
  ┃ Topic     ┃ Partition ┃ Current Offset  ┃ End Offset  ┃ Lag   ┃
  ┡━━━━━━━━━━━╇━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━╇━━━━━━━┩
  │ orders    │ 0         │ 15,100          │ 15,234      │ 134   │
  │ orders    │ 1         │ 14,800          │ 14,891      │ 91    │
  │ orders    │ 2         │ 14,950          │ 15,102      │ 152   │
  │ orders    │ 3         │ 14,500          │ 14,567      │ 67    │
  │ orders    │ 4         │ 15,700          │ 15,890      │ 190   │
  │ orders    │ 5         │ 14,184          │ 14,200      │ 16    │
  └───────────┴───────────┴─────────────────┴─────────────┴───────┘
    Total lag: 650
```

### `kafka group delete`

```bash
kafka group delete backup-consumer
kafka group delete backup-consumer --yes
```

### `kafka group reset-offsets`

Reset consumer group offsets. **`--dry-run` is the default** — you must pass `--execute` to apply.

```bash
# Dry run (show what would change)
kafka group reset-offsets my-group --topic orders --to-earliest

# Execute
kafka group reset-offsets my-group --topic orders --to-earliest --execute

# Reset to latest
kafka group reset-offsets my-group --topic orders --to-latest --execute

# Reset to specific offset
kafka group reset-offsets my-group --topic orders --to-offset 1000 --execute

# Reset to timestamp
kafka group reset-offsets my-group --topic orders --to-datetime "2024-06-01T00:00:00" --execute

# Shift relative to current
kafka group reset-offsets my-group --topic orders --shift-by -100 --execute

# Reset specific partition only
kafka group reset-offsets my-group --topic orders --partition 0 --to-offset 500 --execute
```

| Flag | Description |
|------|-------------|
| `--topic/-t` | Topic name (required) |
| `--partition` | Specific partition (optional, all partitions if omitted) |
| `--to-earliest` | Reset to beginning |
| `--to-latest` | Reset to end |
| `--to-offset INT` | Reset to specific offset |
| `--to-datetime TEXT` | Reset to timestamp (ISO 8601) |
| `--shift-by INT` | Shift relative to current (positive or negative) |
| `--dry-run` | Show plan without executing (default) |
| `--execute` | Apply the offset reset |

Dry-run output:

```
Offset Reset Plan (DRY RUN):
  Group: my-group
  Topic: orders

  ┏━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━┓
  ┃ Partition ┃ Current Offset  ┃ New Offset    ┃ Change  ┃
  ┡━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━┩
  │ 0         │ 15,100          │ 0             │ -15,100 │
  │ 1         │ 14,800          │ 0             │ -14,800 │
  │ 2         │ 14,950          │ 0             │ -14,950 │
  └───────────┴─────────────────┴───────────────┴─────────┘

  ⚠ This is a dry run. Use --execute to apply changes.
```

---

## `kafka produce`

Send messages to a topic.

```bash
# Interactive mode — type messages line by line, Ctrl+D to finish
kafka produce my-topic

# Single message
kafka produce my-topic --message "hello world"
kafka produce my-topic -m "hello world"

# With key
kafka produce my-topic --key "user-123" --message '{"event": "click"}'

# With headers
kafka produce my-topic -m "payload" --header "source=web" --header "trace-id=abc123"

# From file (one message per line)
kafka produce my-topic --file messages.jsonl

# From file with key extraction
kafka produce my-topic --file messages.jsonl --key-field "id"

# Rate limited
kafka produce my-topic --file messages.jsonl --rate 100

# To specific partition
kafka produce my-topic -m "hello" --partition 0

# With compression
kafka produce my-topic --file messages.jsonl --compression gzip

# With Schema Registry
kafka produce my-topic --value-format avro --schema-subject my-topic-value \
  --message '{"field1": "value1"}'
```

| Flag | Short | Description |
|------|-------|-------------|
| `TOPIC` | | Topic name (positional, required) |
| `--message` | `-m` | Message value |
| `--key` | `-k` | Message key |
| `--header` | | Header `KEY=VALUE` (repeatable) |
| `--partition` | `-p` | Target partition |
| `--file` | `-f` | Read messages from file (JSONL, one per line) |
| `--key-field` | | JSON field to extract as key (with `--file`) |
| `--value-format` | | Serialization: `string` (default), `json`, `avro`, `protobuf` |
| `--key-format` | | Key serialization: `string` (default), `json` |
| `--schema-subject` | | Schema Registry subject name |
| `--schema-id` | | Schema Registry schema ID |
| `--rate` | | Max messages per second |
| `--acks` | | Acks: `0`, `1`, `all` (default: `all`) |
| `--compression` | | Compression: `none`, `gzip`, `snappy`, `lz4`, `zstd` |

Output:

```
✓ Delivered: orders[2]@15,235 (key=user-123)
✓ Delivered: orders[0]@15,236 (key=user-456)
✗ Failed: orders - Message too large

Delivery Report:
  Total:     3
  Delivered: 2
  Failed:    1
```

---

## `kafka consume`

Read messages from a topic.

```bash
# Consume latest messages (live tail)
kafka consume my-topic

# From beginning
kafka consume my-topic --from-beginning

# First N messages
kafka consume my-topic --from-beginning --limit 10

# With consumer group (commits offsets)
kafka consume my-topic --group my-reader

# Specific partition and offset
kafka consume my-topic --partition 0 --offset 42

# From timestamp
kafka consume my-topic --from-timestamp "2024-06-01T00:00:00"

# Continuous follow mode
kafka consume my-topic --follow

# Timeout after N seconds of no messages
kafka consume my-topic --timeout 30

# JSON output (for piping)
kafka consume my-topic --from-beginning --limit 5 --output json

# Raw value only (for piping)
kafka consume my-topic --from-beginning --limit 5 --output raw

# With Schema Registry deserialization
kafka consume my-topic --schema-registry --from-beginning

# Show timestamps
kafka consume my-topic --from-beginning --timestamps
```

| Flag | Short | Description |
|------|-------|-------------|
| `TOPIC` | | Topic name (positional, required) |
| `--group` | `-g` | Consumer group ID (enables offset commit) |
| `--from-beginning` | `-b` | Start from earliest offset |
| `--from-timestamp` | | Start from ISO 8601 timestamp |
| `--partition` | `-p` | Consume specific partition only |
| `--offset` | | Start offset (requires `--partition`) |
| `--limit` | `-n` | Max messages to consume then exit |
| `--timeout` | `-t` | Exit after N seconds of no messages |
| `--follow` | `-f` | Keep consuming (like `tail -f`) |
| `--value-format` | | Deserialization: `string` (default), `json`, `hex`, `base64`, `avro`, `protobuf` |
| `--key-format` | | Key deserialization: `string` (default), `json`, `hex` |
| `--schema-registry` | | Auto-deserialize using Schema Registry |
| `--no-headers` | | Omit message headers |
| `--timestamps` | | Show message timestamps |

Table output (default):

```
                    Messages: orders (acme-corp/dev)
┏━━━━━━━━━━━┳━━━━━━━━┳━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┓
┃ Partition ┃ Offset ┃ Key         ┃ Value                                          ┃
┡━━━━━━━━━━━╇━━━━━━━━╇━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┩
│ 0         │ 100    │ user-123    │ {"event":"click","page":"/products"}            │
│ 2         │ 201    │ user-456    │ {"event":"purchase","amount":99.99}             │
│ 1         │ 150    │ user-789    │ {"event":"signup","source":"google"}            │
└───────────┴────────┴─────────────┴────────────────────────────────────────────────┘
  3 messages consumed. Ctrl+C to stop.
```

JSON output (`--output json`):

```json
{"topic":"orders","partition":0,"offset":100,"key":"user-123","value":"{\"event\":\"click\"}","timestamp":"2024-06-01T10:30:00Z"}
{"topic":"orders","partition":2,"offset":201,"key":"user-456","value":"{\"event\":\"purchase\"}","timestamp":"2024-06-01T10:30:01Z"}
```

Raw output (`--output raw`):

```
{"event":"click","page":"/products"}
{"event":"purchase","amount":99.99}
{"event":"signup","source":"google"}
```

---

## `kafka schema`

Schema Registry management. See [SCHEMA_REGISTRY.md](SCHEMA_REGISTRY.md) for detailed documentation.

| Command | Description |
|---------|-------------|
| `kafka schema list` | List all subjects |
| `kafka schema get SUBJECT` | Get schema (latest or specific version) |
| `kafka schema versions SUBJECT` | List all versions of a subject |
| `kafka schema create SUBJECT --file FILE` | Register a new schema version |
| `kafka schema delete SUBJECT` | Soft/hard delete subject or version |
| `kafka schema test SUBJECT --file FILE` | Test compatibility |
| `kafka schema config` | Get/set compatibility level |

---

## `kafka acl`

ACL (Access Control List) management.

### `kafka acl list`

```bash
kafka acl list
kafka acl list --principal "User:alice"
kafka acl list --topic orders
kafka acl list --output json
```

```
                          ACLs (acme-corp/prod)
┏━━━━┳━━━━━━━━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━━━━┳━━━━━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━━━━━┓
┃ #  ┃ Principal        ┃ Resource ┃ Name        ┃ Pattern   ┃ Operation  ┃ Permission ┃
┡━━━━╇━━━━━━━━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━━━━╇━━━━━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━━━━━┩
│ 1  │ User:alice       │ TOPIC    │ orders      │ LITERAL   │ READ       │ ALLOW      │
│ 2  │ User:alice       │ TOPIC    │ orders      │ LITERAL   │ WRITE      │ ALLOW      │
│ 3  │ User:alice       │ GROUP    │ order-*     │ PREFIXED  │ READ       │ ALLOW      │
│ 4  │ User:bob         │ TOPIC    │ payments    │ LITERAL   │ READ       │ ALLOW      │
│ 5  │ User:analytics   │ TOPIC    │ *           │ LITERAL   │ READ       │ ALLOW      │
└────┴─────────────────┴──────────┴─────────────┴───────────┴────────────┴────────────┘
```

### `kafka acl create`

```bash
# Interactive
kafka acl create

# Non-interactive
kafka acl create \
  --principal "User:alice" \
  --topic orders \
  --operation read \
  --permission allow

# With prefix pattern
kafka acl create \
  --principal "User:alice" \
  --topic "order-" \
  --pattern-type prefixed \
  --operation read \
  --permission allow

# Consumer group ACL
kafka acl create \
  --principal "User:alice" \
  --group "order-processor" \
  --operation read \
  --permission allow

# Multiple operations
kafka acl create --principal "User:alice" --topic orders --operation read
kafka acl create --principal "User:alice" --topic orders --operation write
kafka acl create --principal "User:alice" --topic orders --operation describe
```

| Flag | Description |
|------|-------------|
| `--principal` | Principal string, e.g. `User:alice` (required) |
| `--topic` | Topic resource name |
| `--group` | Consumer group resource name |
| `--cluster-resource` | Cluster-level resource (flag, no value) |
| `--transactional-id` | Transactional ID resource |
| `--operation` | `read`, `write`, `create`, `delete`, `alter`, `describe`, `all` (required) |
| `--permission` | `allow` (default), `deny` |
| `--host` | Host pattern (default: `*`) |
| `--pattern-type` | `literal` (default), `prefixed` |
| `--yes` | Skip confirmation |

### `kafka acl delete`

```bash
kafka acl delete --principal "User:alice" --topic orders --operation read
kafka acl delete --principal "User:alice" --topic orders --operation read --yes
```

---

## `kafka history`

View CLI command history.

```bash
kafka history                  # Show recent commands (default: 50)
kafka history -n 10            # Last 10
kafka history --clear          # Clear all history
```

```
                    Command History
┏━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━┓
┃ #  ┃ Command                                     ┃ Last Run            ┃
┡━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━┩
│ 1  │ kafka topic list                            │ 2024-06-15 14:30:02 │
│ 2  │ kafka consume orders --from-beginning -n 5  │ 2024-06-15 14:25:11 │
│ 3  │ kafka config use acme-corp prod             │ 2024-06-15 13:10:45 │
│ 4  │ kafka group describe order-processor        │ 2024-06-14 09:22:30 │
└────┴─────────────────────────────────────────────┴─────────────────────┘
```

History file: `~/.kafka-cli/history.jsonl`

---

## Implementation Checklist — Phase 1 (Core)

Phase 1 focuses on the foundation and essential Kafka operations. Schema Registry, ACLs, and advanced serialization are deferred to Phase 2.

### Phase 1A: Foundation

| # | Task | Module | Files | Status |
|---|------|--------|-------|--------|
| 1 | Project scaffold (`pyproject.toml`, `Makefile`, `.gitignore`) | build | `pyproject.toml`, `Makefile`, `.gitignore` | [ ] |
| 2 | Package entry point | main | `__init__.py`, `__main__.py`, `main.py` | [ ] |
| 3 | Config Pydantic models | models | `models/config.py` | [ ] |
| 4 | Config load/save | core | `core/config.py` | [ ] |
| 5 | Context resolution (org/cluster + overrides) | core | `core/context.py` | [ ] |
| 6 | Rich console + theme helpers | ui | `ui/__init__.py`, `ui/console.py` | [ ] |
| 7 | Questionary prompt wrappers | ui | `ui/prompts.py` | [ ] |
| 8 | Input validators | utils | `utils/validators.py` | [ ] |
| 9 | Byte/timestamp formatters | utils | `utils/formatters.py` | [ ] |

### Phase 1B: Config Commands

| # | Task | Command | Files | Status |
|---|------|---------|-------|--------|
| 10 | `kafka init` — setup wizard | `kafka init` | `commands/init.py` | [ ] |
| 11 | `kafka config list` — list orgs/clusters | `kafka config list` | `commands/config.py`, `ui/tables.py` | [ ] |
| 12 | `kafka config use` — switch context | `kafka config use` | `commands/config.py` | [ ] |
| 13 | `kafka config current` — show active config | `kafka config current` | `commands/config.py` | [ ] |
| 14 | `kafka config delete` — remove cluster | `kafka config delete` | `commands/config.py` | [ ] |
| 15 | `kafka config test` — test connection | `kafka config test` | `commands/config.py` | [ ] |

### Phase 1C: Kafka Client & Cluster

| # | Task | Command | Files | Status |
|---|------|---------|-------|--------|
| 16 | `KafkaClientFactory` — build config, create clients | — | `core/client.py` | [ ] |
| 17 | Exception hierarchy (`ConnectionError`, `AuthError`, `OperationError`) | — | `core/client.py` | [ ] |
| 18 | Cluster Pydantic models | — | `models/cluster.py` | [ ] |
| 19 | `kafka cluster info` — cluster metadata | `kafka cluster info` | `commands/cluster.py`, `ui/tables.py` | [ ] |
| 20 | `kafka cluster health` — broker health | `kafka cluster health` | `commands/cluster.py`, `ui/tables.py` | [ ] |
| 21 | `kafka cluster brokers` — list brokers | `kafka cluster brokers` | `commands/cluster.py`, `ui/tables.py` | [ ] |

### Phase 1D: Topic Management

| # | Task | Command | Files | Status |
|---|------|---------|-------|--------|
| 22 | Topic Pydantic models | — | `models/topic.py` | [ ] |
| 23 | `KafkaAdminService` — topic operations | — | `core/admin_client.py` | [ ] |
| 24 | `kafka topic list` | `kafka topic list` | `commands/topic.py`, `ui/tables.py` | [ ] |
| 25 | `kafka topic create` (interactive + non-interactive) | `kafka topic create` | `commands/topic.py` | [ ] |
| 26 | `kafka topic describe` | `kafka topic describe` | `commands/topic.py`, `ui/tables.py` | [ ] |
| 27 | `kafka topic delete` | `kafka topic delete` | `commands/topic.py` | [ ] |
| 28 | `kafka topic alter` (config + partitions) | `kafka topic alter` | `commands/topic.py` | [ ] |

### Phase 1E: Consumer Group Management

| # | Task | Command | Files | Status |
|---|------|---------|-------|--------|
| 29 | Consumer group Pydantic models | — | `models/group.py` | [ ] |
| 30 | `KafkaAdminService` — group operations | — | `core/admin_client.py` | [ ] |
| 31 | `kafka group list` | `kafka group list` | `commands/group.py`, `ui/tables.py` | [ ] |
| 32 | `kafka group describe` | `kafka group describe` | `commands/group.py`, `ui/tables.py` | [ ] |
| 33 | `kafka group delete` | `kafka group delete` | `commands/group.py` | [ ] |
| 34 | `kafka group reset-offsets` (dry-run + execute) | `kafka group reset-offsets` | `commands/group.py`, `ui/tables.py` | [ ] |
| 35 | `kafka topic consume-offsets` | `kafka topic consume-offsets` | `commands/topic.py`, `ui/tables.py` | [ ] |

### Phase 1F: Produce & Consume (Basic)

| # | Task | Command | Files | Status |
|---|------|---------|-------|--------|
| 36 | Message Pydantic models | — | `models/message.py` | [ ] |
| 37 | `ProducerService` — send + delivery report | — | `core/producer.py` | [ ] |
| 38 | String/JSON serializers | — | `serializers/base.py`, `serializers/string.py`, `serializers/json.py` | [ ] |
| 39 | `kafka produce` — single message (`-m`) | `kafka produce` | `commands/produce.py` | [ ] |
| 40 | `kafka produce` — with key + headers | `kafka produce` | `commands/produce.py` | [ ] |
| 41 | `kafka produce` — from file (`--file`) | `kafka produce` | `commands/produce.py` | [ ] |
| 42 | `ConsumerService` — consume + streaming display | — | `core/consumer.py` | [ ] |
| 43 | `kafka consume` — basic (latest, `--from-beginning`, `--limit`) | `kafka consume` | `commands/consume.py`, `ui/tables.py` | [ ] |
| 44 | `kafka consume` — with group (`--group`) | `kafka consume` | `commands/consume.py` | [ ] |
| 45 | `kafka consume` — output formats (`table`, `json`, `raw`) | `kafka consume` | `commands/consume.py` | [ ] |
| 46 | `kafka consume` — `--follow`, `--timeout` | `kafka consume` | `commands/consume.py` | [ ] |

### Phase 1G: History & Polish

| # | Task | Command | Files | Status |
|---|------|---------|-------|--------|
| 47 | Command history recording | — | `core/history.py` | [ ] |
| 48 | `kafka history` (list + clear) | `kafka history` | `commands/history.py`, `ui/tables.py` | [ ] |
| 49 | `--output json` support on all list/describe commands | — | all `commands/*.py` | [ ] |
| 50 | Ctrl+C graceful shutdown | — | `main.py`, `commands/consume.py` | [ ] |

### Summary

| Sub-phase | Items | Scope |
|-----------|-------|-------|
| **1A** Foundation | 9 | Scaffold, config models, UI primitives |
| **1B** Config Commands | 6 | `kafka init`, `kafka config *` |
| **1C** Kafka Client & Cluster | 6 | Client factory, `kafka cluster *` |
| **1D** Topic Management | 7 | `kafka topic *` |
| **1E** Consumer Groups | 7 | `kafka group *`, `kafka topic consume-offsets` |
| **1F** Produce & Consume | 11 | `kafka produce`, `kafka consume` (string/JSON only) |
| **1G** History & Polish | 4 | `kafka history`, JSON output, graceful shutdown |
| **Total** | **50** | |

### Deferred to Phase 2

| Feature | Commands |
|---------|----------|
| Schema Registry | `kafka schema *` |
| ACL Management | `kafka acl *` |
| Avro serializer | `--value-format avro`, `--schema-registry` |
| Protobuf serializer | `--value-format protobuf` |
| JSON Schema serializer | `--value-format json-schema` |
| Produce from stdin pipe | `echo "msg" \| kafka produce` |
| Produce interactive mode | `kafka produce my-topic` (line-by-line) |
| Consume `--from-timestamp` | Timestamp-based offset seek |
| Consume `--partition --offset` | Partition-specific consume |
| `kafka cluster topics-summary` | Aggregated cluster stats |
| Clipboard integration | Auto-copy on key create etc. |
| Shell completion | `kafka --install-completion` |