# Schema Registry

## Overview

`kafka schema` commands manage schemas in a Confluent-compatible Schema Registry. Supports Avro, JSON Schema, and Protobuf formats.

Schema Registry must be configured in the cluster config:

```yaml
clusters:
  dev:
    bootstrap_servers: "localhost:9092"
    schema_registry:
      url: "http://localhost:8081"
      auth:                          # Optional
        username: "sr-user"
        password: "sr-pass"
```

## Commands

### List Subjects

```bash
kafka schema list
kafka schema list --filter "order*"
kafka schema list --deleted              # Include soft-deleted subjects
```

Output:

```
                    Schema Subjects (dev)
┏━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━━┓
┃ #  ┃ Subject                    ┃ Type     ┃ Versions  ┃
┡━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━━┩
│ 1  │ orders-value               │ AVRO     │ 3         │
│ 2  │ orders-key                 │ AVRO     │ 1         │
│ 3  │ users-value                │ JSON     │ 2         │
│ 4  │ payments-value             │ PROTOBUF │ 1         │
└────┴────────────────────────────┴──────────┴───────────┘
```

### Get Schema

```bash
# Latest version
kafka schema get orders-value

# Specific version
kafka schema get orders-value --version 2

# JSON output
kafka schema get orders-value --output json
```

Output:

```
Schema: orders-value (version 3, ID: 42)
  Type:          AVRO
  Compatibility: BACKWARD

  Schema:
  {
    "type": "record",
    "name": "Order",
    "namespace": "com.acme.orders",
    "fields": [
      {"name": "order_id", "type": "string"},
      {"name": "customer_id", "type": "string"},
      {"name": "amount", "type": "double"},
      {"name": "status", "type": {"type": "enum", "name": "Status", "symbols": ["PENDING", "CONFIRMED", "SHIPPED"]}},
      {"name": "created_at", "type": {"type": "long", "logicalType": "timestamp-millis"}}
    ]
  }
```

### List Versions

```bash
kafka schema versions orders-value
```

Output:

```
                Versions: orders-value
┏━━━━━━━━━┳━━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━┓
┃ Version ┃ Schema ID ┃ Type     ┃ Registered          ┃
┡━━━━━━━━━╇━━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━┩
│ 1       │ 10        │ AVRO     │ 2024-01-15 10:30:00 │
│ 2       │ 25        │ AVRO     │ 2024-03-20 14:15:00 │
│ 3       │ 42        │ AVRO     │ 2024-06-01 09:00:00 │
└─────────┴───────────┴──────────┴─────────────────────┘
```

### Register Schema

```bash
# From file
kafka schema create orders-value --file schemas/order.avsc
kafka schema create orders-value --file schemas/order.avsc --type avro

# JSON Schema
kafka schema create users-value --file schemas/user.json --type json

# Protobuf
kafka schema create payments-value --file schemas/payment.proto --type protobuf
```

Output:

```
✓ Schema registered: orders-value (version 4, ID: 56)
```

### Test Compatibility

Test a schema against the subject's compatibility level before registering:

```bash
kafka schema test orders-value --file schemas/order-v5.avsc
kafka schema test orders-value --file schemas/order-v5.avsc --version 3  # Against specific version
```

Output (compatible):

```
✓ Schema is compatible with orders-value (BACKWARD)
```

Output (incompatible):

```
✗ Schema is NOT compatible with orders-value (BACKWARD)
  - Field 'customer_id' was removed (breaking change for BACKWARD compatibility)
  - Field 'total' has no default value (required by BACKWARD compatibility)
```

### Delete Schema

```bash
# Soft delete (can be recovered)
kafka schema delete orders-value
kafka schema delete orders-value --version 2      # Delete specific version

# Hard delete (permanent, cannot be recovered)
kafka schema delete orders-value --permanent
kafka schema delete orders-value --permanent --yes  # Skip confirmation
```

### Compatibility Configuration

```bash
# Get global compatibility level
kafka schema config

# Get subject-level compatibility
kafka schema config --subject orders-value

# Set global compatibility
kafka schema config --level BACKWARD

# Set subject-level compatibility
kafka schema config --subject orders-value --level FULL
```

## Compatibility Levels

| Level | Description |
|-------|-------------|
| `BACKWARD` | New schema can read data written by the last schema version |
| `BACKWARD_TRANSITIVE` | New schema can read data written by all previous schema versions |
| `FORWARD` | Last schema version can read data written by the new schema |
| `FORWARD_TRANSITIVE` | All previous schema versions can read data written by the new schema |
| `FULL` | Both backward and forward compatible with the last schema version |
| `FULL_TRANSITIVE` | Both backward and forward compatible with all previous schema versions |
| `NONE` | No compatibility checks |

## Producing with Schema Registry

```bash
# Produce with Avro schema (auto-serialization)
kafka produce orders --value-format avro --schema-subject orders-value \
  --message '{"order_id": "123", "customer_id": "C1", "amount": 99.99, "status": "PENDING", "created_at": 1704067200000}'

# Produce with schema ID
kafka produce orders --value-format avro --schema-id 42 \
  --message '{"order_id": "124", "customer_id": "C2", "amount": 50.0, "status": "CONFIRMED", "created_at": 1704153600000}'
```

## Consuming with Schema Registry

```bash
# Auto-detect and deserialize from Schema Registry
kafka consume orders --schema-registry --from-beginning --limit 5

# Specify format explicitly
kafka consume orders --value-format avro --schema-registry --from-beginning
```

Output:

```
                    Messages: orders (5 messages)
┏━━━━━━━━━━━┳━━━━━━━┳━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┓
┃ Partition ┃ Offset┃ Key    ┃ Value                                               ┃
┡━━━━━━━━━━━╇━━━━━━━╇━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┩
│ 0         │ 0     │ 123    │ {"order_id":"123","customer_id":"C1","amount":99.99} │
│ 0         │ 1     │ 124    │ {"order_id":"124","customer_id":"C2","amount":50.0}  │
│ 1         │ 0     │ 125    │ {"order_id":"125","customer_id":"C3","amount":75.5}  │
└───────────┴───────┴────────┴─────────────────────────────────────────────────────┘
```

## Schema File Examples

### Avro (`order.avsc`)

```json
{
  "type": "record",
  "name": "Order",
  "namespace": "com.acme.orders",
  "fields": [
    {"name": "order_id", "type": "string"},
    {"name": "customer_id", "type": "string"},
    {"name": "amount", "type": "double"},
    {"name": "status", "type": {"type": "enum", "name": "Status", "symbols": ["PENDING", "CONFIRMED", "SHIPPED", "DELIVERED"]}},
    {"name": "created_at", "type": {"type": "long", "logicalType": "timestamp-millis"}}
  ]
}
```

### JSON Schema (`user.json`)

```json
{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "title": "User",
  "type": "object",
  "properties": {
    "user_id": {"type": "string"},
    "email": {"type": "string", "format": "email"},
    "name": {"type": "string"},
    "created_at": {"type": "string", "format": "date-time"}
  },
  "required": ["user_id", "email", "name"]
}
```

### Protobuf (`payment.proto`)

```protobuf
syntax = "proto3";
package com.acme.payments;

message Payment {
  string payment_id = 1;
  string order_id = 2;
  double amount = 3;
  string currency = 4;
  PaymentStatus status = 5;

  enum PaymentStatus {
    PENDING = 0;
    COMPLETED = 1;
    FAILED = 2;
    REFUNDED = 3;
  }
}
```