import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.kafka.common.serialization.StringSerializer
import org.jsoup.Jsoup
import play.api.libs.json.Json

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

    println(s"Found ${csvFiles.length} CSV file(s). Starting to send data to kafka")

    for (file <- csvFiles) {
      println(s"---Processing File: ${file.getName} ---")
      val source = Source.fromFile(file)

      for (line <- source.getLines()) {
        val columns = line.split("\t")

        if (columns.length > 60) {
          val eventID = columns(0)
          val url = columns(60)

          if (url.startsWith("http")) {

            var realTitle = "Title Not Found"
            try{
              val doc = Jsoup.connect(url).timeout(5000).get()
              val titleElement = doc.title()
              if(titleElement != null && titleElement.nonEmpty){
                realTitle = titleElement
              }
            } catch {
              case e: Exception =>
                realTitle = url.split("/").last.replace("-", " ")
            }

            val jsonMessage = Json.stringify(Json.obj(
              "eventID" -> eventID,
              "url" -> url,
              "title" -> realTitle,
              "timestamp" -> System.currentTimeMillis().toString

            ))

            val record = new ProducerRecord[String,String](topic, jsonMessage)
            producer.send(record)

            println(s"Sent: [$realTitle] from $url")

            Thread.sleep(200)
          }
        }
      }
      source.close()
    }
    producer.close()
    println("Finshed sending all data from all files!")
  }
}