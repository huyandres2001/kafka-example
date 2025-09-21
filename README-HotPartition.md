# Kafka Hot Partition Solutions Demo

This project demonstrates various solutions to the Kafka hot partitioning problem using Spring Kafka.

## Quick Start

### 1. Setup Kafka
Run the setup script to start Kafka and create the demo topic:
```bash
kafka-setup.bat
```

This will:
- Start Zookeeper and Kafka server
- Create `hot-partition-orders` topic with 8 partitions
- Display topic configuration

### 2. Start the Application
```bash
mvn spring-boot:run
```

### 3. Monitor Partitions
Run the monitoring script in a separate terminal:
```bash
kafka-monitor.bat
```

## Demo Scenarios

### Scenario 1: Basic Hot Partition Problem
```bash
curl -X POST http://localhost:8080/hot-partition-demo/demonstrate-problem
```

This sends 100 orders with basic customer ID keys, then 100 orders with composite keys to show the difference.

### Scenario 2: Compare Key Strategies
```bash
# Basic strategy (causes hot partitions)
curl -X POST http://localhost:8080/hot-partition-demo/simulate-high-volume/basic
```
```bash
# Composite key strategy (better distribution)
curl -X POST http://localhost:8080/hot-partition-demo/simulate-high-volume/composite
```
```bash
# Smart strategy (adaptive based on customer type)
curl -X POST http://localhost:8080/hot-partition-demo/simulate-high-volume/smart
```
```bash
# Null key strategy (round-robin, no ordering)
curl -X POST http://localhost:8080/hot-partition-demo/simulate-high-volume/null
```

## Solutions Implemented

### 1. Composite Keys (`CompositeKey.java`)
- **Daily composite**: `customer-id:yyyyMMdd`
- **Hourly composite**: `customer-id:yyyyMMddHH` 
- **Sub-key composite**: `customer-id:sub-N`

### 2. Custom Partitioner (`LoadAwarePartitioner.java`)
- Detects hot keys based on prefixes
- Uses round-robin for hot keys
- Standard hash partitioning for regular keys

### 3. Smart Key Strategy (`SmartKeyStrategy.java`)
- **Enterprise customers**: Hourly composite keys
- **High-volume customers**: Random sub-keys (1-10)
- **Regular customers**: Daily composite keys
- **Analytics events**: Null keys for even distribution

### 4. Partition Monitoring (`PartitionMonitor.java`)
- Real-time partition distribution tracking
- Consumer lag monitoring
- Coefficient of variation calculation for skew detection
- Automatic alerts for hot partitions

## Key Classes

- `HotPartitionProducerService`: Different key strategies
- `HotPartitionConsumer`: Message processing with partition awareness
- `HotPartitionConfig`: Producer configurations with custom partitioner
- `PartitionMonitor`: Real-time monitoring and alerting

## Monitoring

### Application Logs
Watch the application logs for partition distribution reports every 30 seconds.

### Kafka Monitoring Script
Use `kafka-monitor.bat` to:
- Monitor consumer group lag
- Check partition offsets
- View topic details
- Reset consumer offsets
- Create additional consumers

### Key Metrics to Watch
- **Partition Message Distribution**: Should be relatively even
- **Consumer Lag**: Watch for specific partitions with high lag
- **Coefficient of Variation**: 
  - < 0.3: Healthy distribution
  - 0.3-0.5: Moderate skew
  - > 0.5: Hot partition problem

## Hot Partition Indicators

1. **Uneven partition distribution** in logs
2. **High coefficient of variation** (> 0.5)
3. **Consumer lag concentrated** on specific partitions
4. **Processing bottlenecks** on certain consumer threads

## Solutions Summary

| Strategy | Use Case | Pros | Cons |
|----------|----------|------|------|
| Composite Key | Time-based ordering needed | Maintains some ordering, better distribution | More complex key management |
| Custom Partitioner | Known hot keys | Handles specific hot keys well | Requires key knowledge upfront |
| Smart Strategy | Mixed workload | Adaptive to customer types | Business logic complexity |
| Null Keys | No ordering needed | Perfect distribution | No ordering guarantees |

## Configuration

Key configuration properties in `application.properties`:
```properties
hotpartition.orders.topic.name=hot-partition-orders
hotpartition.consumer.group.id=hot-partition-consumer-group
```

Kafka binary location: `C:\Programs\kafka_2.13-4.1.0\kafka_2.13-4.1.0\bin`