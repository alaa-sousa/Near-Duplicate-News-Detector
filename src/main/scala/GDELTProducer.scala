import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.kafka.common.serialization.StringSerializer
import org.jsoup.Jsoup
import play.api.libs.json.Json
import scala.collection.mutable

import java.io.File
import java.util.Properties
import scala.io.Source

object GDELTProducer {
  def main(args: Array[String]): Unit = {
    val props = new Properties()
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)

    val producer = new KafkaProducer[String, String](props)
    val topic = "news-stream"

    val dataFolder = new File("data")

    if (!dataFolder.exists() || !dataFolder.isDirectory) {
      println("Error: The 'data' folder does not exist. Please create it and add your CSV files.")
      sys.exit(1)
    }

    val csvFiles = dataFolder.listFiles().filter(_.getName.endsWith(".CSV"))

    if (csvFiles.isEmpty) {
      println("No CSV files found in the 'data' folder.")
      sys.exit(1)
    }

    val seenUrls = mutable.Set[String]()

    println(s"Found ${csvFiles.length} CSV file(s). Starting to send data to kafka")

    for (file <- csvFiles) {
      println(s"---Processing File: ${file.getName} ---")
      val source = Source.fromFile(file)

      for (line <- source.getLines()) {
        val columns = line.split("\t")

        if (columns.length > 60) {
          val eventID = columns(0)
          val url = columns(60)

          if (url.startsWith("http") && !seenUrls.contains(url)) {
            seenUrls.add(url)

            var realTitle = "Title Not Found"
            try{
              val doc = Jsoup.connect(url)
                .timeout(3000)
                .userAgent("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36")
                .get()
              val ogTitle = doc.select("meta[property=og:title]").attr("content")
              val h1Title = doc.select("h1").text()
              val docTitle = doc.title()

              realTitle = Seq(ogTitle, h1Title, docTitle)
                .map(_.trim)
                .find(t => t.nonEmpty && t.length > 10)
                .getOrElse(url.split("/").last.replace("-", " "))

            } catch {
              case e: Exception =>
                realTitle = url.split("/").last.replace("-", " ")
            }
            val publishedTime = if (columns.length > 59) columns(59) else System.currentTimeMillis().toString

            val jsonMessage = Json.stringify(Json.obj(
              "eventID" -> eventID,
              "url" -> url,
              "title" -> realTitle,
              "event_time" -> publishedTime,

            ))

            val record = new ProducerRecord[String,String](topic, jsonMessage)
            producer.send(record)

            println(s"Sent: [$realTitle] from $url")

            Thread.sleep(50)
          }
        }
      }
      source.close()
    }
    producer.close()
    println("Finshed sending all data from all files!")
  }
}