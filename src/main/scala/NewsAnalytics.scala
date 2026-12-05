import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/** Batch analytics for clustered news records. */
object NewsAnalytics {
  private val inputSchema = StructType(Seq(
    StructField("id", StringType, nullable = true),
    StructField("url", StringType, nullable = true),
    StructField("source", StringType, nullable = true),
    StructField("title", StringType, nullable = true),
    StructField("event_time", StringType, nullable = true),
    StructField("story_id", StringType, nullable = true)
  ))

  def main(args: Array[String]): Unit = {
    val input = argValue(args, "--input").getOrElse("Arab Work/sample_news.csv")
    val outputDir = argValue(args, "--output").getOrElse("Arab Work/output")
    val writeMongo = args.contains("--write-mongo")
    val mongoUri = sys.env.getOrElse("MONGODB_URI", "mongodb://localhost:27017")

    val spark = SparkSession.builder()
      .appName("NearDuplicateNewsAnalytics")
      .master(sys.env.getOrElse("SPARK_MASTER", "local[*]"))
      .getOrCreate()

    try {
      val articles = readArticles(spark, input)
      val stories = aggregateStories(articles)
      val topStories = stories.orderBy(desc("article_count"), desc("latest_event_time")).limit(10)

      Files.createDirectories(Paths.get(outputDir))
      writeDashboardFiles(articles, stories, topStories, outputDir)
      if (writeMongo) writeMongoDocuments(stories, mongoUri)

      println(s"Processed ${articles.count()} unique articles into ${stories.count()} stories.")
      println(s"Dashboard data written to $outputDir")
      if (writeMongo) println("Story documents written to MongoDB database news_detector, collection story_clusters.")
    } finally {
      spark.stop()
    }
  }

  private def argValue(args: Array[String], key: String): Option[String] =
    args.sliding(2).collectFirst { case Array(`key`, value) => value }

  private def readArticles(spark: SparkSession, input: String): DataFrame = {
    val raw = spark.read
      .option("header", "true")
      .option("mode", "PERMISSIVE")
      .csv(input)

    val missingColumns = inputSchema.fieldNames.filterNot(raw.columns.contains)
    require(missingColumns.isEmpty, s"Input is missing required columns: ${missingColumns.mkString(", ")}")

    val timeText = col("event_time")
    raw.select(
      trim(col("id")).as("id"),
      trim(col("url")).as("url"),
      trim(col("source")).as("source"),
      trim(col("title")).as("title"),
      coalesce(
        to_timestamp(timeText),
        to_timestamp(timeText, "yyyy-MM-dd'T'HH:mm:ssX"),
        to_timestamp(timeText, "yyyy-MM-dd HH:mm:ss"),
        to_timestamp(timeText, "yyyy-MM-dd")
      ).as("event_time"),
      trim(col("story_id")).as("story_id")
    ).filter(
      col("id").isNotNull && length(col("id")) > 0 &&
        col("story_id").isNotNull && length(col("story_id")) > 0
    ).dropDuplicates("id")
  }

  private def aggregateStories(articles: DataFrame): DataFrame = {
    articles.groupBy("story_id").agg(
      count(lit(1)).as("article_count"),
      countDistinct("source").as("source_count"),
      sort_array(collect_set("source")).as("sources"),
      sort_array(collect_set("url")).as("urls"),
      min("event_time").as("first_event_time"),
      max("event_time").as("latest_event_time"),
      first("title", ignoreNulls = true).as("example_title")
    ).withColumn("is_duplicate_story", col("article_count") > 1)
  }

  private def writeDashboardFiles(
    articles: DataFrame,
    stories: DataFrame,
    topStories: DataFrame,
    outputDir: String
  ): Unit = {
    val dir = Paths.get(outputDir)
    val summary = s"""{"total_articles":${articles.count()},"total_stories":${stories.count()},"duplicate_stories":${stories.filter(col("article_count") > 1).count()},"unique_sources":${articles.select("source").where(col("source").isNotNull && length(col("source")) > 0).distinct().count()}}"""
    val storyJson = topStories.toJSON.collect().mkString("[", ",", "]")
    val allStoriesJson = stories.orderBy(desc("article_count"), desc("latest_event_time")).toJSON.collect().mkString("[", ",", "]")
    Files.write(dir.resolve("summary.json"), summary.getBytes(StandardCharsets.UTF_8))
    Files.write(dir.resolve("top_stories.json"), storyJson.getBytes(StandardCharsets.UTF_8))
    Files.write(dir.resolve("all_stories.json"), allStoriesJson.getBytes(StandardCharsets.UTF_8))
  }

  private def writeMongoDocuments(stories: DataFrame, mongoUri: String): Unit = {
    stories.write
      .format("mongodb")
      .mode("append")
      .option("connection.uri", mongoUri)
      .option("database", "news_detector")
      .option("collection", "story_clusters")
      .save()
  }
}
