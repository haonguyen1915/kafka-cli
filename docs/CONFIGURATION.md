# Configuration

## Config File Location

```
~/.kafka-cli/config.yaml
```

Created automatically by `kafka init`. All CLI state is stored in this directory:

```
~/.kafka-cli/
├── config.yaml          # Organizations, clusters, auth
└── history.jsonl        # Command history
```

## Config Schema

```yaml
organizations:
  <org-id>:                          # Slug identifier (e.g., "acme-corp")
    name: <string>                   # Display name
    clusters:
      <cluster-name>:               # Cluster name (e.g., "dev", "staging", "prod")
        bootstrap_servers: <string>  # Required. Comma-separated broker list
        auth:                        # Optional. Default: no auth
          mechanism: <string>        # none | sasl_plain | sasl_scram_256 | sasl_scram_512 | ssl
          username: <string>
          password: <string>
          security_protocol: <string>  # PLAINTEXT | SSL | SASL_PLAINTEXT | SASL_SSL
          ssl_ca_location: <path>
          ssl_cert_location: <path>
          ssl_key_location: <path>
          ssl_key_password: <string>
        schema_registry:             # Optional
          url: <string>
          auth:
            username: <string>
            password: <string>
        properties:                  # Optional. Extra librdkafka properties
          <key>: <value>

default:
  organization: <org-id>
  cluster: <cluster-name>
```

## Full Example

```yaml
organizations:
  acme-corp:
    name: "Acme Corporation"
    clusters:
      dev:
        bootstrap_servers: "localhost:9092"
        auth:
          mechanism: "none"
        schema_registry:
          url: "http://localhost:8081"

      staging:
        bootstrap_servers: "kafka-stg-1:9092,kafka-stg-2:9092,kafka-stg-3:9092"
        auth:
          mechanism: "sasl_plain"
          username: "staging-user"
          password: "staging-pass"
          security_protocol: "SASL_SSL"
          ssl_ca_location: "/etc/kafka/certs/ca.pem"
        schema_registry:
          url: "https://schema-registry-stg:8081"
          auth:
            username: "sr-user"
            password: "sr-pass"

      prod:
        bootstrap_servers: "kafka-prod-1:9092,kafka-prod-2:9092,kafka-prod-3:9092"
        auth:
          mechanism: "sasl_scram_256"
          username: "${KAFKA_PROD_USER}"
          password: "${KAFKA_PROD_PASSWORD}"
          security_protocol: "SASL_SSL"
          ssl_ca_location: "/etc/kafka/certs/prod-ca.pem"
        schema_registry:
          url: "https://schema-registry-prod:8081"
          auth:
            username: "${SR_PROD_USER}"
            password: "${SR_PROD_PASSWORD}"
        properties:
          request.timeout.ms: "30000"
          socket.timeout.ms: "10000"

  fintech-inc:
    name: "FinTech Inc"
    clusters:
      production:
        bootstrap_servers: "pkc-xxxxx.us-east-1.aws.confluent.cloud:9092"
        auth:
          mechanism: "sasl_plain"
          username: "${CONFLUENT_API_KEY}"
          password: "${CONFLUENT_API_SECRET}"
          security_protocol: "SASL_SSL"
        schema_registry:
          url: "https://psrc-xxxxx.us-east-1.aws.confluent.cloud"
          auth:
            username: "${CONFLUENT_SR_KEY}"
            password: "${CONFLUENT_SR_SECRET}"

default:
  organization: "acme-corp"
  cluster: "dev"
```

## Environment Variable Expansion

Config values support `${VAR}` syntax. Variables are resolved from the OS environment at runtime.

```yaml
auth:
  username: "${KAFKA_USERNAME}"
  password: "${KAFKA_PASSWORD}"
```

This allows storing sensitive credentials in environment variables or `.env` files instead of the config file.

## Multi-Cluster Workflow

### Initial Setup

```bash
# First run — creates org + first cluster
kafka init
# Org ID: acme-corp
# Org Name: Acme Corporation
# Cluster: dev
# Bootstrap: localhost:9092
# Auth: none

# Add staging cluster to same org
kafka init
# Select: acme-corp
# Cluster: staging
# Bootstrap: kafka-stg-1:9092,kafka-stg-2:9092
# Auth: SASL/PLAIN
# ...
```

### Switching Clusters

```bash
# Interactive switch
kafka config use

# Direct switch
kafka config use acme-corp prod

# Check current context
kafka config current
```

Output of `kafka config current`:

```
Current Context
  Organization: acme-corp (Acme Corporation)
  Cluster:      prod
  Bootstrap:    kafka-prod-1:9092,kafka-prod-2:9092,kafka-prod-3:9092
  Auth:         SASL/SCRAM-SHA-256
  Schema Reg:   https://schema-registry-prod:8081
```

### Context Override (Temporary)

Run any command against a different cluster without switching:

```bash
# List topics on prod while default is dev
kafka topic list --org acme-corp --cluster prod

# Short form
kafka topic list -o acme-corp -c prod
```

The `--org/-o` and `--cluster/-c` flags are available on all commands that connect to Kafka.

## Viewing Config

```bash
# List all organizations and clusters
kafka config list
```

Output:

```
                    Kafka CLI Configuration
┏━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┓
┃ Organization ┃ Cluster             ┃ Auth      ┃ Bootstrap Servers                       ┃
┡━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┩
│ acme-corp    │ dev (active)        │ none      │ localhost:9092                          │
│ acme-corp    │ staging             │ SASL/PLAIN│ kafka-stg-1:9092,kafka-stg-2:9092,...   │
│ acme-corp    │ prod                │ SCRAM-256 │ kafka-prod-1:9092,kafka-prod-2:9092,... │
│ fintech-inc  │ production          │ SASL/PLAIN│ pkc-xxxxx.us-east-1.aws.confluent.cloud │
└──────────────┴─────────────────────┴───────────┴─────────────────────────────────────────┘
```

## Deleting a Cluster Config

```bash
# With confirmation
kafka config delete acme-corp staging

# Skip confirmation
kafka config delete acme-corp staging --yes
```

## Testing Connection

```bash
# Test current cluster
kafka config test

# Test specific cluster
kafka config test --org acme-corp --cluster prod
```

## Extra librdkafka Properties

The `properties` field passes arbitrary key-value pairs directly to the librdkafka configuration. Useful for tuning timeouts, buffer sizes, etc.

```yaml
properties:
  request.timeout.ms: "30000"
  socket.timeout.ms: "10000"
  message.max.bytes: "10485760"
  fetch.max.bytes: "52428800"
```

See [librdkafka configuration](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) for all available properties.