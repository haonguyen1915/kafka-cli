# Authentication

## Supported Mechanisms

| Mechanism | Config `mechanism` | Required Fields |
|-----------|-------------------|-----------------|
| No auth | `none` | _(none)_ |
| SASL/PLAIN | `sasl_plain` | `username`, `password`, `security_protocol` |
| SASL/SCRAM-SHA-256 | `sasl_scram_256` | `username`, `password`, `security_protocol` |
| SASL/SCRAM-SHA-512 | `sasl_scram_512` | `username`, `password`, `security_protocol` |
| SSL (one-way TLS) | `ssl` | `ssl_ca_location`, `security_protocol: SSL` |
| mTLS (mutual TLS) | `ssl` | `ssl_ca_location`, `ssl_cert_location`, `ssl_key_location` |

## Security Protocols

| Protocol | Wire Encryption | Authentication |
|----------|----------------|----------------|
| `PLAINTEXT` | No | No |
| `SSL` | Yes (TLS) | Certificates |
| `SASL_PLAINTEXT` | No | SASL mechanism |
| `SASL_SSL` | Yes (TLS) | SASL + TLS |

## Configuration Examples

### No Authentication (Local Development)

```yaml
clusters:
  dev:
    bootstrap_servers: "localhost:9092"
    auth:
      mechanism: "none"
```

### SASL/PLAIN

Common for managed Kafka services (Confluent Cloud, Aiven, etc.).

```yaml
clusters:
  staging:
    bootstrap_servers: "broker1:9092,broker2:9092"
    auth:
      mechanism: "sasl_plain"
      username: "my-user"
      password: "my-password"
      security_protocol: "SASL_SSL"
      ssl_ca_location: "/etc/kafka/certs/ca.pem"    # Optional: custom CA
```

### SASL/SCRAM-SHA-256

More secure than PLAIN. Password is not sent in cleartext over SASL.

```yaml
clusters:
  prod:
    bootstrap_servers: "broker1:9092,broker2:9092,broker3:9092"
    auth:
      mechanism: "sasl_scram_256"
      username: "${KAFKA_USER}"
      password: "${KAFKA_PASSWORD}"
      security_protocol: "SASL_SSL"
      ssl_ca_location: "/etc/kafka/certs/ca.pem"
```

### SASL/SCRAM-SHA-512

Same as SCRAM-256 but with SHA-512 hash.

```yaml
clusters:
  prod:
    bootstrap_servers: "broker1:9092,broker2:9092"
    auth:
      mechanism: "sasl_scram_512"
      username: "${KAFKA_USER}"
      password: "${KAFKA_PASSWORD}"
      security_protocol: "SASL_SSL"
```

### SSL (One-Way TLS)

Server certificate verification only. No client certificate.

```yaml
clusters:
  secure:
    bootstrap_servers: "broker1:9093"
    auth:
      mechanism: "ssl"
      security_protocol: "SSL"
      ssl_ca_location: "/etc/kafka/certs/ca.pem"
```

### mTLS (Mutual TLS)

Both server and client present certificates. Common in enterprise environments.

```yaml
clusters:
  enterprise:
    bootstrap_servers: "broker1:9093,broker2:9093"
    auth:
      mechanism: "ssl"
      security_protocol: "SSL"
      ssl_ca_location: "/etc/kafka/certs/ca.pem"
      ssl_cert_location: "/etc/kafka/certs/client.pem"
      ssl_key_location: "/etc/kafka/certs/client-key.pem"
      ssl_key_password: "${SSL_KEY_PASSWORD}"    # Optional: if key is encrypted
```

## Confluent Cloud Setup

```yaml
organizations:
  my-company:
    name: "My Company"
    clusters:
      confluent-prod:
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
```

To get credentials:
1. Go to [Confluent Cloud Console](https://confluent.cloud)
2. Navigate to your cluster → API Keys → Create Key
3. For Schema Registry: Schema Registry → API Credentials → Create

Set environment variables:

```bash
export CONFLUENT_API_KEY="XXXXXXXXXXXXXXXX"
export CONFLUENT_API_SECRET="xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
export CONFLUENT_SR_KEY="XXXXXXXXXXXXXXXX"
export CONFLUENT_SR_SECRET="xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
```

## Amazon MSK Setup

### IAM Authentication

```yaml
clusters:
  msk-prod:
    bootstrap_servers: "b-1.mycluster.xxxxx.kafka.us-east-1.amazonaws.com:9098"
    auth:
      mechanism: "sasl_plain"
      security_protocol: "SASL_SSL"
    properties:
      sasl.mechanism: "AWS_MSK_IAM"
      sasl.jaas.config: "software.amazon.msk.auth.iam.IAMLoginModule required;"
```

### SCRAM Authentication

```yaml
clusters:
  msk-prod:
    bootstrap_servers: "b-1.mycluster.xxxxx.kafka.us-east-1.amazonaws.com:9096"
    auth:
      mechanism: "sasl_scram_512"
      username: "${MSK_USERNAME}"
      password: "${MSK_PASSWORD}"
      security_protocol: "SASL_SSL"
```

## Schema Registry Authentication

Schema Registry auth is configured independently from Kafka broker auth.

### Basic Auth (Username/Password)

```yaml
schema_registry:
  url: "https://schema-registry:8081"
  auth:
    username: "sr-user"
    password: "sr-password"
```

### No Auth

```yaml
schema_registry:
  url: "http://localhost:8081"
```

## Security Best Practices

1. **Use environment variables** for credentials: `${KAFKA_PASSWORD}` instead of plaintext
2. **Use SASL_SSL** (not SASL_PLAINTEXT) to encrypt credentials in transit
3. **Use SCRAM** over PLAIN when possible — passwords are not sent in cleartext
4. **Restrict config file permissions**: `chmod 600 ~/.kafka-cli/config.yaml`
5. **Rotate credentials** regularly, especially for production clusters
6. **Use separate credentials** per cluster/environment

## Interactive Setup

Running `kafka init` walks through auth configuration interactively:

```
? Authentication mechanism:
  > None (no auth)
    SASL/PLAIN
    SASL/SCRAM-SHA-256
    SASL/SCRAM-SHA-512
    SSL (one-way TLS)
    mTLS (mutual TLS)

? Username: my-user
? Password: ********
? Security protocol:
  > SASL_SSL (recommended)
    SASL_PLAINTEXT

? SSL CA certificate path (optional): /etc/kafka/certs/ca.pem
? Test connection now? [Y/n]: Y
  ✓ Connected to broker1:9092 (3 brokers, 42 topics)
```