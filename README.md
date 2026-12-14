# Near-Duplicate-News-Detector
Real-Time Near-Duplicate News Detector using Spark and MinHash LSH

## 🏗️ Architecture
[GDELT CSV] → [Scala Producer] → [Kafka: news-stream] → [Spark Streaming + MinHash LSH] → [MongoDB] → [Dashboard]

## Run

Start Kafka and MongoDB:
```
docker compose up -d
```

create the kafka topic:
```
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --topic news-stream --bootstrap-server localhost:9092
```

if `news-stream` is not listed
```
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --create --topic news-stream --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

run the DashboardServer `sbt shell` or from the file 
```
runMain DashboardServer 
```

run the StreamingJob `sbt shell` or from the file
```
runMain newsdetector.eyas.StreamingJob --mongo mongodb://localhost:27017
```

run the GDELTProducer `sbt shell` or from the file
```
runMain GDELTProducer
```