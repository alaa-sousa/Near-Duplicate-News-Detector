# Near-Duplicate-News-Detector
Real-Time Near-Duplicate News Detector using Spark and MinHash LSH

## Requirements
- Java 17 or 21 (Spark 4 does not run on Java 8)
- sbt
- Docker Desktop

On Windows Spark also needs `winutils.exe` and `hadoop.dll`:
1. Make a folder `C:\hadoop\bin`
2. Download into it:
   - https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.6/bin/winutils.exe
   - https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.6/bin/hadoop.dll
3. Set the environment variable `HADOOP_HOME=C:\hadoop` and add `C:\hadoop\bin` to `Path`

## Run

Get the data (GDELT GKG files have the article titles):
```
sbt "runMain newsdetector.eyas.DownloadGkg day=2026-12-01 hours=2"
sbt "runMain newsdetector.eyas.PrepareGkgData input=data/raw output=data/articles"
```

Start Kafka:
```
docker compose up -d
```

See the messages arriving in Kafka:
```
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --topic news-stream --bootstrap-server localhost:9092
```

Send news with the producer (reads the GDELT files in `data/`):
```
sbt "runMain GDELTProducer"
```

Start the streaming job (terminal 1):
```
sbt "runMain newsdetector.eyas.StreamingJob source=kafka"
```

Or send the prepared GKG articles for testing (terminal 2, 20 articles per second):
```
sbt "runMain newsdetector.eyas.TestProducer input=data/articles rate=20"
```

Results are written to `output/history` (articles with `story_id`), `output/duplicates` (matched pairs) and `output/window_counts`.

CSV for the MongoDB step (columns `id,url,source,title,event_time,story_id`):
```
sbt "runMain newsdetector.eyas.ExportForMongo"
```

MinHash LSH vs exact Jaccard:
```
sbt "runMain newsdetector.eyas.MinHashEvaluation input=data/articles sample=3000"
```

## Full pipeline (all parts together, live)

1. `docker compose up -d` (Kafka + MongoDB), then create the topic once so the stream can start before the producer:
   `docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic news-stream --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1`
2. Start the dashboard: `sbt "runMain DashboardServer"` and open http://127.0.0.1:8080/
3. Start the stream and let it write the stories to MongoDB after every batch:
   `sbt "runMain newsdetector.eyas.StreamingJob source=kafka mongo=mongodb://localhost:27017"`
4. In another window send news: `sbt "runMain GDELTProducer"` or the test producer above.
   The dashboard reads MongoDB every 5 seconds, so new stories show up while the stream runs.

Batch way (the same stories, after the stream is stopped):
```
sbt "runMain newsdetector.eyas.ExportForMongo"
sbt 'runMain NewsAnalytics --input "output/stories_csv" --output "src/main/output" --write-mongo'
```

Before a new run delete the `checkpoints` and `output` folders, otherwise the stream continues from where it stopped.

Stop Kafka and MongoDB:
```
docker compose down
```
