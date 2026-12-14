package newsdetector.eyas

import newsdetector.common._
import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord}
import org.apache.spark.sql.SparkSession

import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import java.util.Properties

object TestProducer {
  def main(args: Array[String]): Unit = {
    val input = Config.get(args, "input", "data/articles")
    val servers = Config.get(args, "servers", "localhost:9092")
    val topic = Config.get(args, "topic", "news-stream")
    val perSecond = Config.getInt(args, "rate", 20)
    val limit = Config.getInt(args, "limit", 0)
    val skip = Config.getInt(args, "skip", 0)

    val spark = SparkSession.builder()
      .appName("TestProducer")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    val all = spark.read.json(input)
      .select("id", "url", "source", "title", "published")
      .orderBy("published")
      .collect()
    val rows = if (limit > 0) all.slice(skip, skip + limit) else all.drop(skip)
    spark.stop()

    val props = new Properties()
    props.put("bootstrap.servers", servers)
    props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer")
    props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer")
    val producer = new KafkaProducer[String, String](props)

    val mapper = new ObjectMapper()
    val timeFormat = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")

    println(s"sending ${rows.length} articles to $topic, $perSecond per second")
    var sent = 0
    for (row <- rows) {
      val article = new java.util.LinkedHashMap[String, String]()
      article.put("id", row.getAs[String]("id"))
      article.put("url", row.getAs[String]("url"))
      article.put("source", row.getAs[String]("source"))
      article.put("title", row.getAs[String]("title"))
      article.put("published", row.getAs[String]("published"))
      article.put("event_time", row.getAs[String]("published"))
      
      producer.send(new ProducerRecord[String, String](topic, article.get("id"), mapper.writeValueAsString(article)))
      sent += 1

      if (sent % perSecond == 0) {
        Thread.sleep(1000)
        if (sent % (perSecond * 10) == 0) println(s"sent $sent")
      }
    }

    producer.flush()
    producer.close()
    println(s"done, sent $sent articles")
  }
}
