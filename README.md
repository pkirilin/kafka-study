# Kafka Study

This project is a .NET application to demonstrate a message-driven architecture using Kafka. It includes examples of producers and consumers, and showcases the outbox pattern for reliable messaging.

**⚠️ It is made only for educational purposes and it not supposed to cover all production environment cases.**

## Features

- **Kafka Integration**: Demonstrates how to produce and consume messages using `Confluent.Kafka` library.
- **Inbox Pattern**: Implements Inbox Pattern to ensure reliable and idempotent processing of incoming messages
- **Outbox Pattern**: Implements the transactional outbox pattern to ensure data consistency between the application's database and Kafka topics.
- **Multiple Partitions**: parallel message processing with multiple consumers, each reading from its own partition for scalability.
- **Docker Compose Setup**: Includes a `compose.yaml` for easy local development setup of Kafka, Zookeeper, and PostgreSQL.
- **REST API**: Provides a simple API to trigger message production.

## Local Development

### Prerequisites

- Docker and Docker Compose
- .NET SDK 9.0

### Setup

1. **Start Infrastructure**:
    Launch the required services (Kafka, Zookeeper, PostgreSQL, and Kafka UI) using Docker Compose.

    ```bash
    docker compose up -d
    ```

    - Kafka broker will be available at `localhost:9092`.
    - PostgreSQL will be available at `localhost:5432`.
    - Kafka UI will be available at `http://localhost:7777`.

2. **Launch .NET Application**:
    Navigate to the `KafkaStudy/KafkaStudy` directory and run the application.

    ```bash
    cd KafkaStudy/KafkaStudy
    dotnet run
    ```

    The application will be running on a port specified in the console output (e.g., `http://localhost:5254`).

## Endpoints

The following endpoints are available to interact with the application.

### Create Order

Creates a new order with an outbox message. Used to test the outbox pattern and produce message flow.

- **URL**: `/orders`
- **Method**: `POST`
- **Body**: `{}` (empty JSON object)

**cURL Example:**

```bash
curl -X POST http://localhost:5254/orders -H "Content-Type: application/json" -d '{}'
```

### Create Order Snapshots

Creates a specified number of order outbox messages in parallel. Used for testing consumers under the load.

- **URL**: `/orders/snapshots`
- **Method**: `POST`
- **Body**:

    ```json
    {
      "count": 10
    }
    ```

**cURL Example:**

```bash
curl -X POST http://localhost:5254/orders/snapshots -H "Content-Type: application/json" -d '{"count": 10}'
```

## Resetting Kafka Consumer Offsets

Use the following commands inside the Kafka **broker** container to list, inspect, and reset consumer group offsets.

### 1. List Consumer Groups

```bash
docker exec -it broker \
  kafka-consumer-groups --bootstrap-server broker:9093 --list
```

Shows all active consumer groups.

### 2. Describe a Consumer Group

```bash
docker exec -it broker \
  kafka-consumer-groups --bootstrap-server broker:9093 \
  --describe --group <group-id>
```

Displays partitions, current offsets, lag, and assignments for `<group-id>`.

### 3. Reset Offsets to Earliest

```bash
docker exec -it broker \
  kafka-consumer-groups --bootstrap-server broker:9093 \
  --group <group-id> \
  --topic order \
  --reset-offsets --to-earliest --execute
```

Moves offsets for topic `order` back to the beginning, so the consumer reprocesses all messages.

### 4. Dry Run (Preview Only)

```bash
docker exec -it broker \
  kafka-consumer-groups --bootstrap-server broker:9093 \
  --group <group-id> \
  --topic order \
  --reset-offsets --to-earliest --dry-run
```

Shows the offset changes without applying them.

After running reset, restart your consumer to re-read messages.

## Increase partitions

```bash
docker exec broker kafka-topics --alter --topic order --partitions 2 --bootstrap-server broker:9093
```
