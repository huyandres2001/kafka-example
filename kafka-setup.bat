@echo off
echo Starting Kafka with Docker...

docker run -d --name kafka-demo -p 9092:9092 apache/kafka:4.1.0

echo Waiting for Kafka to start...
timeout /t 15 /nobreak >nul

echo Creating hot-partition-orders topic with 8 partitions...
docker exec kafka-demo /opt/kafka/bin/kafka-topics.sh --create --topic hot-partition-orders --partitions 8 --replication-factor 1 --bootstrap-server localhost:9092

echo Displaying topic configuration...
docker exec kafka-demo /opt/kafka/bin/kafka-topics.sh --describe --topic hot-partition-orders --bootstrap-server localhost:9092

echo Kafka setup complete! Topic created with 8 partitions.
echo To stop: docker stop kafka-demo
echo To remove: docker rm kafka-demo
pause