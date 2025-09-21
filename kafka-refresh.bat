echo Deleting old topics...
docker exec kafka-demo /opt/kafka/bin/kafka-topics.sh --delete --topic hot-partition-orders --bootstrap-server localhost:9092

echo Recreating new topics
docker exec kafka-demo /opt/kafka/bin/kafka-topics.sh --create --topic hot-partition-orders --partitions 8 --replication-factor 1 --bootstrap-server localhost:9092