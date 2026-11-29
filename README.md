# Kafka Multi-Cluster Publish Service

- **Code Coverage**: 38.7% (Target: 10%)

A Go-based REST API that enables publishing messages to multiple Apache Kafka clusters dynamically. It features JWT authentication with in-memory revocation, structured JSON logging with `zerolog`, connection caching per cluster, SASL authentication (PLAIN/SCRAM), and SSL/TLS configuration including Java Keystore (JKS) truststore loading or remote PEM certificate downloading.

---

## Features

- **Multi-Cluster Support**: Map dynamically configured Kafka clusters via index-based environment variables (`KAFKA_CLUSTERS_<N>_*`).
- **REST API Endpoint**: Synchronous publishing and topic discovery over a unified HTTP/JSON interface.
- **JWT Authentication & Logout**: HS256 JWT protection with self-cleaning in-memory token blacklist.
- **Zero CGO Dependency**: Built using `github.com/segmentio/kafka-go` (pure Go implementation).
- **Fast Structured JSON Logging**: Complete logging using `github.com/rs/zerolog` (stdout for Loki ingestion).
- **Robust TLS/SSL Configuration**:
  - Load Java Keystore (`.jks`) truststores dynamically.
  - Load PEM certificates from local paths or download them dynamically from remote HTTPS URLs (e.g. Aiven custom CAs).
- **SASL Authentication**: Parses standard JAAS configurations to support `PLAIN`, `SCRAM-SHA-256`, and `SCRAM-SHA-512` mechanisms.
- **Graceful Shutdown**: Automatically closes client writers and terminates connection pools upon receiving OS signals (`SIGINT`/`SIGTERM`).

---

## Configuration

Configurations are loaded from a `.env` file at the root of the project (or specified via `ENV_PATH`).

### `.env` File Example
Create a `.env` file containing:

```env
PORT=8080
READ_TIMEOUT_SECONDS=15
WRITE_TIMEOUT_SECONDS=15
LOG_LEVEL=info

# Authentication Configuration
LOGIN_USERNAME=admin
LOGIN_PASSWORD=admin
JWT_SECRET=your-secure-jwt-secret-key

# Kafka Cluster 0 Configuration (e.g., dev cluster)
KAFKA_CLUSTERS_0_NAME="dev"
KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS="kafka-dev-kanggara75.c.aivencloud.com:24227"
KAFKA_CLUSTERS_0_PROPERTIES_SASL_MECHANISM="PLAIN"
KAFKA_CLUSTERS_0_PROPERTIES_SECURITY_PROTOCOL="SASL_SSL"
KAFKA_CLUSTERS_0_PROPERTIES_SASL_JAAS_CONFIG="org.apache.kafka.common.security.plain.PlainLoginModule required username=\"my-username\" password=\"my-password\";"
KAFKA_CLUSTERS_0_PROPERTIES_REQUEST_TIMEOUT_MS="60000"
KAFKA_CLUSTERS_0_PROPERTIES_DEFAULT_API_TIMEOUT_MS="60000"
KAFKA_CLUSTERS_0_PROPERTIES_SOCKET_CONNECTION_SETUP_TIMEOUT_MS="60000"
KAFKA_CLUSTERS_0_PROPERTIES_SSL_CA_LOCATION="https://gist.githubusercontent.com/KAnggara75/3cd04916f8f0719f924b234f15d89fb2/raw/9b9e8e0d1e3a044a04e11b7fc072be094d7d267d/kafka-dev-kanggara75.pem"

# Kafka Cluster 1 Configuration (e.g., staging cluster using JKS)
KAFKA_CLUSTERS_1_NAME="staging"
KAFKA_CLUSTERS_1_BOOTSTRAPSERVERS="staging-broker1:9092,staging-broker2:9092"
KAFKA_CLUSTERS_1_PROPERTIES_SECURITY_PROTOCOL="SSL"
KAFKA_CLUSTERS_1_PROPERTIES_SSL_TRUSTSTORE_LOCATION="/opt/staging-truststore.jks"
KAFKA_CLUSTERS_1_PROPERTIES_SSL_TRUSTSTORE_PASSWORD="my-truststore-password"
```

---

## API Endpoints

### Summary of Routes

| Method | Path | Auth Required | Description |
|---|---|---|---|
| `GET` | `/health` | No | Service health check |
| `POST` | `/api/v1/login` | No | Authenticate and obtain Bearer JWT token |
| `POST` | `/api/v1/publish/{clusterName}/{topic}` | Yes (`Bearer <token>`) | Publish message to a Kafka topic |
| `GET` | `/api/v1/clusters` | Yes (`Bearer <token>`) | List all configured clusters |
| `GET` | `/api/v1/{clusterName}/topic` | Yes (`Bearer <token>`) | List available topics in a cluster |
| `POST` | `/api/v1/logout` | Yes (`Bearer <token>`) | Revoke token and add to in-memory blacklist |

---

### 1. Health Check
Checks if the HTTP API service is running.

- **Method**: `GET`
- **Path**: `/health`
- **Response**: `200 OK`
  ```json
  {
    "status": "UP"
  }
  ```

#### Example `curl`:
```bash
curl -i http://localhost:8080/health
```

---

### 2. User Login
Authenticates credentials and returns a Bearer JWT token (24-hour expiration).

- **Method**: `POST`
- **Path**: `/api/v1/login`
- **Request Headers**:
  - `Content-Type: application/json`
- **Request Body (JSON)**:
  - `username` (string, required)
  - `password` (string, required)
- **Response**:
  - `200 OK`
    ```json
    {
      "token": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9..."
    }
    ```
  - `401 Unauthorized`
    ```json
    {
      "status": "error",
      "message": "Invalid credentials"
    }
    ```

#### Example `curl`:
```bash
curl -i -X POST http://localhost:8080/api/v1/login \
  -H "Content-Type: application/json" \
  -d '{"username": "admin", "password": "admin"}'
```

---

### 3. Get Configured Clusters
Retrieves a list of configured Kafka cluster names and their broker addresses. Requires Bearer authentication.

- **Method**: `GET`
- **Path**: `/api/v1/clusters`
- **Request Headers**:
  - `Authorization: Bearer <TOKEN>`
- **Response**: `200 OK`
  ```json
  {
    "clusters": [
      {
        "name": "dev",
        "brokers": ["kafka-dev-kanggara75.c.aivencloud.com:24227"]
      }
    ]
  }
  ```

#### Example `curl`:
```bash
curl -i http://localhost:8080/api/v1/clusters \
  -H "Authorization: Bearer <TOKEN>"
```

---

### 4. Get Cluster Topics
Retrieves a list of all non-internal topics in a specific Kafka cluster. Requires Bearer authentication.

- **Method**: `GET`
- **Path**: `/api/v1/{clusterName}/topic`
  - `clusterName`: The name configured in environment variables (e.g. `dev`, `staging`).
- **Request Headers**:
  - `Authorization: Bearer <TOKEN>`
- **Response**: `200 OK`
  ```json
  {
    "topics": [
      "app-notifications",
      "user-events"
    ]
  }
  ```

#### Example `curl`:
```bash
curl -i http://localhost:8080/api/v1/dev/topic \
  -H "Authorization: Bearer <TOKEN>"
```

---

### 5. Publish Message
Publishes a message to a specific cluster and topic synchronously (`MaxAttempts: 3`). Requires Bearer authentication.

- **Method**: `POST`
- **Path**: `/api/v1/publish/{clusterName}/{topic}`
  - `clusterName`: The target Kafka cluster name (e.g. `dev`, `staging`).
  - `topic`: The destination Kafka topic name.
- **Request Headers**:
  - `Content-Type: application/json`
  - `Authorization: Bearer <TOKEN>`
- **Request Body (JSON)**:
  - `key` (string, optional): Partition routing key.
  - `value` (string, required): Message value payload.
- **Response**:
  - `200 OK`
    ```json
    {
      "status": "success",
      "message": "Message published successfully"
    }
    ```
  - `400 Bad Request` (Invalid payload / missing required fields)
    ```json
    {
      "status": "error",
      "message": "Value is required"
    }
    ```
  - `401 Unauthorized` (Missing, invalid, expired, or blacklisted token)
    ```json
    {
      "status": "error",
      "message": "Invalid or expired token"
    }
    ```
  - `500 Internal Server Error` (Broker connection failure / unconfigured cluster)
    ```json
    {
      "status": "error",
      "message": "cluster \"nonexistent\" is not defined in configuration"
    }
    ```

#### Example `curl`:
```bash
curl -i -X POST \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer <TOKEN>" \
  -d '{"key": "user-login-event", "value": "{\"user_id\": 12345, \"status\": \"success\"}"}' \
  http://localhost:8080/api/v1/publish/dev/user-events-topic
```

---

### 6. User Logout
Invalidates the current Bearer token by placing it on an in-memory blacklist until its expiration.

- **Method**: `POST`
- **Path**: `/api/v1/logout`
- **Request Headers**:
  - `Authorization: Bearer <TOKEN>`
- **Response**: `200 OK`
  ```json
  {
    "status": "success",
    "message": "Logged out successfully"
  }
  ```

#### Example `curl`:
```bash
curl -i -X POST http://localhost:8080/api/v1/logout \
  -H "Authorization: Bearer <TOKEN>"
```

---

## Getting Started

### 1. Pre-requisites
Make sure you have Go installed:
```bash
go version
```

### 2. Install Dependencies
Download and tidy dependencies:
```bash
go mod tidy
```

### 3. Run Unit Tests
Verify and run tests:
```bash
go test ./...
```

### 4. Run the Service
Start the HTTP API server:
```bash
go run cmd/rest2kafka/main.go
```
The server will boot and begin listening on the port configured in `.env` (default is `:8080`, or `:8888` in Docker).

---

## Directory Structure

```text
rest2kafka/
├── .context/             # Baseline project memory (architecture, decisions, codebase map)
├── cmd/
│   └── rest2kafka/
│       └── main.go       # Application entrypoint & graceful shutdown
├── internal/
│   ├── config/           # Configuration structs & parser
│   ├── handler/          # HTTP API handlers, routing, auth & blacklist
│   ├── kafka/            # Multi-cluster writer pool, SASL, and TLS/JKS loaders
│   ├── model/            # Shared DTOs & response/request structs
│   └── service/          # Business service layer interface
├── AGENTS.md             # AI coding agent workspace instructions
├── Dockerfile            # Multi-stage container build
├── .env                  # Local configurations (git-ignored)
└── .gitignore            # Git exclusion rules
```
