import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.time.{Instant, LocalDateTime}
import java.util.{Date, LinkedHashMap}
import java.util.concurrent.Executors

import com.fasterxml.jackson.databind.ObjectMapper
import com.mongodb.client.{MongoClient, MongoClients, MongoCollection}
import com.mongodb.client.model.Sorts
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.bson.Document

import scala.jdk.CollectionConverters._

/** Serves the dashboards and reads their data from MongoDB. */
object DashboardServer {
  private val databaseName = "news_detector"
  private val collectionName = "story_clusters"
  private val dashboardDir = Paths.get("src", "main", "dashboard")
  private val jsonMapper = new ObjectMapper()

  def main(args: Array[String]): Unit = {
    val mongoUri = sys.env.getOrElse("MONGODB_URI", "mongodb://localhost:27017")
    val host = sys.env.getOrElse("DASHBOARD_HOST", "127.0.0.1")
    val port = sys.env.getOrElse("DASHBOARD_PORT", "8080").toInt
    val mongoClient = MongoClients.create(mongoUri)

    try {
      mongoClient.getDatabase("admin").runCommand(new Document("ping", 1))
      val stories = mongoClient.getDatabase(databaseName).getCollection(collectionName)
      startServer(host, port, stories, mongoClient)
    } catch {
      case error: Throwable =>
        mongoClient.close()
        throw error
    }
  }

  private def startServer(
    host: String,
    port: Int,
    stories: MongoCollection[Document],
    mongoClient: MongoClient
  ): Unit = {
    val server = HttpServer.create(new InetSocketAddress(host, port), 0)
    val executor = Executors.newFixedThreadPool(4)
    server.setExecutor(executor)

    server.createContext("/api/dashboard", exchange => {
      if (exchange.getRequestMethod != "GET") {
        send(exchange, 405, "{\"error\":\"Only GET is supported.\"}", "application/json; charset=utf-8")
      } else {
        try {
          val rows = stories.find()
            .sort(Sorts.orderBy(Sorts.descending("article_count"), Sorts.descending("latest_event_time")))
            .into(new java.util.ArrayList[Document]())
            .asScala
            .toVector
          val storyJson = rows.map(toDashboardStory)
          val summary = makeSummary(storyJson)
          val response = new LinkedHashMap[String, Object]()
          response.put("summary", summary)
          response.put("stories", storyJson.asJava)
          send(exchange, 200, jsonMapper.writeValueAsString(response), "application/json; charset=utf-8")
        } catch {
          case error: Throwable =>
            val errorBody = new LinkedHashMap[String, String]()
            errorBody.put("error", "MongoDB read failed. Check that the service is running and MONGODB_URI is correct.")
            val body = jsonMapper.writeValueAsString(errorBody)
            send(exchange, 503, body, "application/json; charset=utf-8")
        }
      }
    })

    server.createContext("/", exchange => servePage(exchange))
    server.start()
    println(s"MongoDB dashboard is ready at http://$host:$port")
    println(s"Reading $databaseName.$collectionName")
    Runtime.getRuntime.addShutdownHook(new Thread(() => {
      server.stop(0)
      executor.shutdown()
      mongoClient.close()
    }))
  }

  private def servePage(exchange: HttpExchange): Unit = {
    if (exchange.getRequestMethod != "GET") {
      send(exchange, 405, "Method not allowed", "text/plain; charset=utf-8")
      return
    }

    val fileName = exchange.getRequestURI.getPath match {
      case "/" | "/index.html" => Some("index.html")
      case "/live" | "/live.html" => Some("live.html")
      case _ => None
    }

    fileName match {
      case Some(name) =>
        val file = dashboardDir.resolve(name).normalize()
        if (!file.startsWith(dashboardDir.normalize()) || !Files.isRegularFile(file)) {
          send(exchange, 404, "Dashboard page not found.", "text/plain; charset=utf-8")
        } else {
          val bytes = Files.readAllBytes(file)
          exchange.getResponseHeaders.set("Content-Type", "text/html; charset=utf-8")
          exchange.getResponseHeaders.set("Cache-Control", "no-store")
          exchange.sendResponseHeaders(200, bytes.length.toLong)
          val output = exchange.getResponseBody
          try output.write(bytes) finally output.close()
        }
      case None => send(exchange, 404, "Not found", "text/plain; charset=utf-8")
    }
  }

  private def toDashboardStory(document: Document): java.util.Map[String, Object] = {
    val story = new LinkedHashMap[String, Object]()
    story.put("story_id", stringValue(document.get("story_id")))
    story.put("article_count", numberValue(document.get("article_count")))
    story.put("source_count", numberValue(document.get("source_count")))
    story.put("sources", stringList(document.get("sources")))
    story.put("urls", stringList(document.get("urls")))
    story.put("first_event_time", timeValue(document.get("first_event_time")))
    story.put("latest_event_time", timeValue(document.get("latest_event_time")))
    story.put("example_title", stringValue(document.get("example_title")))
    story.put("is_duplicate_story", Boolean.box(document.get("article_count") match {
      case number: Number => number.longValue() > 1
      case _ => false
    }))
    story
  }

  private def makeSummary(stories: Vector[java.util.Map[String, Object]]): java.util.Map[String, Object] = {
    val summary = new LinkedHashMap[String, Object]()
    val totalArticles = stories.map(story => story.get("article_count").asInstanceOf[Number].longValue()).sum
    val duplicateStories = stories.count(story => story.get("is_duplicate_story") == java.lang.Boolean.TRUE)
    val uniqueSources = stories.flatMap(_.get("sources").asInstanceOf[java.util.List[String]].asScala).distinct.size
    summary.put("total_articles", Long.box(totalArticles))
    summary.put("total_stories", Int.box(stories.size))
    summary.put("duplicate_stories", Int.box(duplicateStories))
    summary.put("unique_sources", Int.box(uniqueSources))
    summary
  }

  private def stringValue(value: Any): String = Option(value).map(_.toString).getOrElse("")

  private def numberValue(value: Any): java.lang.Number = value match {
    case number: java.lang.Number => number
    case _ => Int.box(0)
  }

  private def stringList(value: Any): java.util.List[String] = value match {
    case list: java.util.List[_] => list.asScala.map(stringValue).toList.asJava
    case sequence: Seq[_] => sequence.map(stringValue).asJava
    case _ => List.empty[String].asJava
  }

  private def timeValue(value: Any): String = value match {
    case date: Date => date.toInstant.toString
    case instant: Instant => instant.toString
    case dateTime: LocalDateTime => dateTime.toString
    case other => Option(other).map(_.toString).getOrElse("")
  }

  private def send(exchange: HttpExchange, status: Int, body: String, contentType: String): Unit = {
    val bytes = body.getBytes(StandardCharsets.UTF_8)
    exchange.getResponseHeaders.set("Content-Type", contentType)
    exchange.getResponseHeaders.set("Cache-Control", "no-store")
    exchange.sendResponseHeaders(status, bytes.length.toLong)
    val output = exchange.getResponseBody
    try output.write(bytes) finally output.close()
  }
}
