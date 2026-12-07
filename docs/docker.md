List the topic
```
docker compose ps
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Create seperate topics and partitions
```
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic hf.models.changes --partitions 6 --replication-factor 1 --config retention.ms=604800000

docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic hf.datasets.changes --partitions 6 --replication-factor 1 --config retention.ms=604800000

docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic osv.pypi.changes --partitions 3 --replication-factor 1 --config retention.ms=604800000
```

Verify
```
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe
```

Check the configs of a topic
```
docker compose exec kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9092 --entity-type topics --entity-name hf.models.changes --describe
```

Topic names
```
hf.models.changes
hf.datasets.changes
osv.pypi.changes
```

Get the current offsets of all partitions in topic
```
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic hf.models.changes --time -1
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic hf.datasets.changes --time -1
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic osv.pypi.changes --time -1
```
