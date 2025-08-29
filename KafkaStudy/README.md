# Kafka Study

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