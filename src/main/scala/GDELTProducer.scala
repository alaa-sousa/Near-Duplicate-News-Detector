import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.kafka.common.serialization.StringSerializer
import org.jsoup.Jsoup
import play.api.libs.json.Json
import scala.collection.mutable
import scala.io.Source
import java.io.File
import java.util.Properties
import java.time.{LocalDateTime, OffsetDateTime, ZoneOffset}
import java.time.format.DateTimeFormatter

object GDELTProducer {

  val outFormat = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
  val gdeltFormat = DateTimeFormatter.ofPattern("yyyyMMddHHmmss")

  val badWords = Seq("access denied", "just a moment", "attention required",
    "forbidden", "page not found", "404", "are you a robot", "subscribe to")

  def isBadTitle(title: String): Boolean = {
    val low = title.toLowerCase
    badWords.exists(word => low.contains(word))
  }

  def getPublishTime(metaTime: String, dateAdded: String): String = {
    try {
      OffsetDateTime.parse(metaTime)
        .withOffsetSameInstant(ZoneOffset.UTC)
        .format(outFormat)
    } catch {
      case e: Exception =>
        LocalDateTime.parse(dateAdded, gdeltFormat).format(outFormat)
    }
  }

  def main(args: Array[String]): Unit = {
    val topic = "news-stream"
    val dataFolder = new File("data")

    if (!dataFolder.exists() || !dataFolder.isDirectory) {
      println("Error: The 'data' folder does not exist.")
      sys.exit(1)
    }

    val csvFiles = dataFolder.listFiles().filter(_.getName.endsWith(".CSV")).sortBy(_.getName)

    if (csvFiles.isEmpty) {
      println("No CSV files found in the 'data' folder.")
      sys.exit(1)
    }

    val seenUrls = mutable.Set[String]()
    val articles = mutable.ArrayBuffer[(String, String, String, String)]()

    for (file <- csvFiles) {
      println(s"--- Reading: ${file.getName} ---")
      val source = Source.fromFile(file, "UTF-8")

      for (line <- source.getLines()) {
        val columns = line.split("\t")

        if (columns.length > 60) {
          val eventID = columns(0)
          val dateAdded = columns(59)
          val url = columns(60)

          if (url.startsWith("http") && !seenUrls.contains(url)) {
            seenUrls.add(url)

            try {
              val doc = Jsoup.connect(url)
                .timeout(3000)
                .userAgent("Mozilla/5.0 (Windows NT 10.0; Win64; x64)")
                .get()

              val ogTitle = doc.select("meta[property=og:title]").attr("content").trim
              val title = if (ogTitle.length > 10) ogTitle else doc.title().trim
              val metaTime = doc.select("meta[property=article:published_time]").attr("content")

              if (title.length > 10 && !isBadTitle(title)) {
                val time = getPublishTime(metaTime, dateAdded)
                articles += ((time, eventID, url, title))
                println(s"OK: [$time] $title")
              } else {
                println(s"Skip (bad title): $url")
              }
            } catch {
              case e: Exception => println(s"Skip (cannot open): $url")
            }
          }
        }
      }
      source.close()
    }

    val sorted = articles.sortBy(_._1)
    println(s"Sending ${sorted.length} articles to Kafka (20 per second)")

    val props = new Properties()
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    val producer = new KafkaProducer[String, String](props)

    for ((time, eventID, url, title) <- sorted) {
      val json = Json.stringify(Json.obj(
        "id" -> url,
        "eventID" -> eventID,
        "url" -> url,
        "title" -> title,
        "event_time" -> time
      ))
      producer.send(new ProducerRecord[String, String](topic, url, json))
      Thread.sleep(50)
    }

    producer.close()
    println("Finished sending all data!")
  }
}