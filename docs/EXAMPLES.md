# Examples

Real-world usage examples and workflows.

## Setup & Configuration

### First-Time Setup

```bash
# Run interactive wizard
kafka init

# Follow prompts:
# ? Organization ID: acme-corp
# ? Organization Name: Acme Corporation
# ? Cluster name: dev
# ? Bootstrap servers: localhost:9092
# ? Authentication: None
# ? Schema Registry URL (optional): http://localhost:8081
# ? Test connection? Yes
# ✓ Connected (1 broker, 12 topics)
# ✓ Configuration saved to ~/.kafka-cli/config.yaml
```

### Add Production Cluster

```bash
kafka init

# ? Select organization: acme-corp
# ? Cluster name: prod
# ? Bootstrap servers: kafka-prod-1:9092,kafka-prod-2:9092,kafka-prod-3:9092
# ? Authentication: SASL/SCRAM-SHA-256
# ? Username: prod-admin
# ? Password: ********
# ? Security protocol: SASL_SSL
# ? SSL CA certificate path: /etc/kafka/certs/ca.pem
# ? Schema Registry URL: https://schema-registry-prod:8081
# ? Schema Registry username: sr-admin
# ? Schema Registry password: ********
# ? Test connection? Yes
# ✓ Connected (3 brokers, 42 topics)
```

### Switch Between Clusters

```bash
# Check current context
kafka config current

# Switch to prod
kafka config use acme-corp prod

# Or interactively
kafka config use

# Quick command on different cluster without switching
kafka topic list --org acme-corp --cluster prod
```

---

## Topic Management

### Create Topics for a New Service

```bash
# Create main topic
kafka topic create order-events -p 6 -r 3 --retention 30d

# Create DLQ (dead letter queue)
kafka topic create order-events.dlq -p 1 -r 3 --retention 90d

# Create compacted topic for state
kafka topic create order-state -p 6 -r 3 --compact

# Verify
kafka topic list --filter "order*"
```

### Inspect a Topic

```bash
# Overview
kafka topic describe order-events

# Check which consumer groups are reading
kafka topic consume-offsets order-events

# Check configuration
kafka topic describe order-events --output json | jq '.configs'
```

### Modify Topic Configuration

```bash
# Increase retention to 90 days
kafka topic alter order-events --config retention.ms=7776000000

# Increase partitions (cannot decrease)
kafka topic alter order-events --partitions 12

# Enable compression
kafka topic alter order-events --config compression.type=lz4
```

### Clean Up Old Topics

```bash
kafka topic delete old-test-topic --yes
```

---

## Producing Messages

### Simple Messages

```bash
# Single message
kafka produce notifications --message "System maintenance at 2am"

# With key (ensures ordering per key)
kafka produce user-events --key "user-123" --message '{"event":"login","ip":"1.2.3.4"}'

# With headers
kafka produce user-events \
  --key "user-123" \
  --message '{"event":"login"}' \
  --header "source=auth-service" \
  --header "trace-id=abc-123-def"
```

### Bulk Produce from File

Create a JSONL file (`events.jsonl`):

```json
{"user_id": "u1", "event": "click", "page": "/home"}
{"user_id": "u2", "event": "purchase", "amount": 99.99}
{"user_id": "u1", "event": "logout"}
```

```bash
# Produce all lines
kafka produce user-events --file events.jsonl

# Use a JSON field as the message key
kafka produce user-events --file events.jsonl --key-field "user_id"

# Rate limit to 50 messages/second
kafka produce user-events --file events.jsonl --key-field "user_id" --rate 50

# With compression
kafka produce user-events --file events.jsonl --compression gzip
```

### Interactive Mode

```bash
kafka produce my-topic
# Type messages line by line:
# > hello world
# ✓ Delivered: my-topic[0]@100
# > another message
# ✓ Delivered: my-topic[1]@50
# > ^D (Ctrl+D to finish)
```

---

## Consuming Messages

### Quick Peek at Recent Messages

```bash
# Last 10 messages
kafka consume order-events --from-beginning --limit 10

# Live tail (like tail -f)
kafka consume order-events --follow
```

### Debug a Specific Partition

```bash
# Read from partition 3, starting at offset 1000
kafka consume order-events --partition 3 --offset 1000 --limit 20
```

### Replay from a Timestamp

```bash
# Read messages from June 1st onwards
kafka consume order-events --from-timestamp "2024-06-01T00:00:00" --limit 100
```

### Consume with Consumer Group

```bash
# Consume with offset tracking
kafka consume order-events --group my-debug-reader --from-beginning

# Next run picks up where it left off
kafka consume order-events --group my-debug-reader
```

### Pipe to Other Tools

```bash
# JSON output for jq processing
kafka consume order-events --from-beginning --limit 100 --output json \
  | jq '.value | fromjson | select(.amount > 100)'

# Raw values only
kafka consume order-events --from-beginning --limit 100 --output raw \
  | grep "error"

# Save to file
kafka consume order-events --from-beginning --output json > orders.jsonl
```

### With Schema Registry

```bash
# Auto-deserialize Avro messages
kafka consume order-events --schema-registry --from-beginning --limit 5

# Explicit format
kafka consume order-events --value-format avro --schema-registry --from-beginning
```

---

## Consumer Group Management

### Monitor Lag

```bash
# List all groups with lag
kafka group list

# Detail for specific group
kafka group describe order-processor
```

### Reset Offsets

```bash
# Preview what would happen (dry run)
kafka group reset-offsets order-processor --topic order-events --to-earliest

# Execute the reset
kafka group reset-offsets order-processor --topic order-events --to-earliest --execute

# Reset to a specific time (e.g., replay last 24 hours)
kafka group reset-offsets order-processor --topic order-events \
  --to-datetime "2024-06-14T00:00:00" --execute

# Skip 100 messages forward
kafka group reset-offsets order-processor --topic order-events \
  --shift-by 100 --execute

# Reset single partition
kafka group reset-offsets order-processor --topic order-events \
  --partition 3 --to-offset 5000 --execute
```

### Clean Up Dead Groups

```bash
# List dead/empty groups
kafka group list --state empty
kafka group list --state dead

# Delete
kafka group delete old-test-consumer --yes
```

---

## Schema Registry

### Register a New Schema

```bash
# Create Avro schema file (order.avsc)
cat > order.avsc << 'EOF'
{
  "type": "record",
  "name": "Order",
  "namespace": "com.acme",
  "fields": [
    {"name": "order_id", "type": "string"},
    {"name": "amount", "type": "double"},
    {"name": "status", "type": "string"}
  ]
}
EOF

# Register
kafka schema create order-events-value --file order.avsc --type avro

# Verify
kafka schema get order-events-value
```

### Evolve a Schema

```bash
# Test compatibility before registering
kafka schema test order-events-value --file order-v2.avsc

# If compatible, register
kafka schema create order-events-value --file order-v2.avsc

# Check versions
kafka schema versions order-events-value
```

### Set Compatibility Levels

```bash
# View current global level
kafka schema config

# Set global level
kafka schema config --level BACKWARD_TRANSITIVE

# Override for specific subject
kafka schema config --subject order-events-value --level FULL
```

---

## ACL Management

### Grant Read Access

```bash
# Allow user alice to read from orders topic
kafka acl create --principal "User:alice" --topic orders --operation read

# Allow alice to use consumer groups starting with "orders-"
kafka acl create --principal "User:alice" --group "orders-" \
  --pattern-type prefixed --operation read
```

### Grant Write Access

```bash
# Allow service account to write to orders topic
kafka acl create --principal "User:order-service" --topic orders --operation write
kafka acl create --principal "User:order-service" --topic orders --operation describe
```

### Review and Audit

```bash
# All ACLs for a user
kafka acl list --principal "User:alice"

# All ACLs for a topic
kafka acl list --topic orders

# All ACLs
kafka acl list
```

### Revoke Access

```bash
kafka acl delete --principal "User:alice" --topic orders --operation write --yes
```

---

## Multi-Cluster Operations

### Compare Topics Across Environments

```bash
# Dev topics
kafka topic list --org acme-corp --cluster dev

# Prod topics
kafka topic list --org acme-corp --cluster prod
```

### Verify Cluster Health

```bash
# Check all clusters
kafka config test --org acme-corp --cluster dev
kafka config test --org acme-corp --cluster staging
kafka config test --org acme-corp --cluster prod
```

### Cross-Environment Debugging

```bash
# Check lag in prod
kafka group describe order-processor --org acme-corp --cluster prod

# Consume recent messages from prod topic
kafka consume order-events --org acme-corp --cluster prod \
  --from-beginning --limit 5

# Compare schema versions between environments
kafka schema versions order-events-value --org acme-corp --cluster dev
kafka schema versions order-events-value --org acme-corp --cluster prod
```

---

## Scripting & Automation

### Health Check Script

```bash
#!/bin/bash
# health-check.sh — Check all configured clusters

for env in dev staging prod; do
  echo "Checking $env..."
  kafka config test --org acme-corp --cluster "$env"
done
```

### Topic Provisioning Script

```bash
#!/bin/bash
# provision-topics.sh — Create standard topics for a new service

SERVICE=$1
PARTITIONS=${2:-6}
REPLICATION=${3:-3}

kafka topic create "${SERVICE}-events" -p "$PARTITIONS" -r "$REPLICATION" --retention 30d --yes
kafka topic create "${SERVICE}-events.dlq" -p 1 -r "$REPLICATION" --retention 90d --yes
kafka topic create "${SERVICE}-state" -p "$PARTITIONS" -r "$REPLICATION" --compact --yes

echo "Topics created for service: $SERVICE"
```

```bash
./provision-topics.sh payment-service 12 3
```

### Export Consumer Group Lag as JSON

```bash
# For monitoring integration
kafka group describe order-processor --output json | jq '{
  group: .group_id,
  state: .state,
  total_lag: .total_lag,
  partitions: [.offsets[] | {partition, lag}]
}'
```

### Produce Test Data

```bash
# Generate and produce test messages
for i in $(seq 1 100); do
  kafka produce test-topic -m "{\"id\": $i, \"timestamp\": \"$(date -Iseconds)\"}" -k "key-$i"
done
```