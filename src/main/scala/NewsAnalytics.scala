import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{
  coalesce,
  col,
  collect_set,
  count,
  countDistinct,
  desc,
  first,
  length,
  lit,
  max,
  min,
  sort_array,
  to_timestamp,
  trim
}
import org.apache.spark.sql.types.{StringType, StructField, StructType}

/** Batch analytics for clustered news records. */
object NewsAnalytics {
  private val inputSchema = StructType(
    Seq(
      StructField("id", StringType, nullable = true),
      StructField("url", StringType, nullable = true),
      StructField("source", StringType, nullable = true),
      StructField("title", StringType, nullable = true),
      StructField("event_time", StringType, nullable = true),
      StructField("story_id", StringType, nullable = true)
    )
  )

  def main(args: Array[String]): Unit = {
    val inputPath = argValue(args, "--input").getOrElse("Arab Work/sample_news.csv")
    val outputPath = argValue(args, "--output").getOrElse("Arab Work/output")
    val shouldWriteToMongo = args.contains("--write-mongo")
    val mongoUri = sys.env.getOrElse("MONGODB_URI", "mongodb://localhost:27017")

    val spark = SparkSession.builder()
      .appName("NearDuplicateNewsAnalytics")
      .master(sys.env.getOrElse("SPARK_MASTER", "local[*]"))
      .getOrCreate()

    try {
      val articles = readArticles(spark, inputPath)
      val stories = aggregateStories(articles)
      val topStories = stories.orderBy(desc("article_count"), desc("latest_event_time")).limit(10)

      Files.createDirectories(Paths.get(outputPath))
      writeDashboardFiles(articles, stories, topStories, outputPath)

      if (shouldWriteToMongo) {
        writeMongoDocuments(stories, mongoUri)
      }

      val articleCount = articles.count()
      val storyCount = stories.count()
      println(s"Processed $articleCount unique articles into $storyCount stories.")
      println(s"Dashboard data written to $outputPath")

      if (shouldWriteToMongo) {
        println("Story documents written to MongoDB database news_detector, collection story_clusters.")
      }
    } finally {
      spark.stop()
    }
  }

  private def argValue(args: Array[String], key: String): Option[String] = {
    args.sliding(2).collectFirst { case Array(`key`, value) => value }
  }

  private def readArticles(spark: SparkSession, input: String): DataFrame = {
    val rawArticles = spark.read
      .option("header", "true")
      .option("mode", "PERMISSIVE")
      .csv(input)

    val requiredColumns = inputSchema.fieldNames
    val missingColumns = requiredColumns.filterNot(rawArticles.columns.contains)
    require(
      missingColumns.isEmpty,
      s"Input is missing required columns: ${missingColumns.mkString(", ")}"
    )

    val eventTimeText = col("event_time")
    val parsedEventTime = coalesce(
      to_timestamp(eventTimeText),
      to_timestamp(eventTimeText, "yyyy-MM-dd'T'HH:mm:ssX"),
      to_timestamp(eventTimeText, "yyyy-MM-dd HH:mm:ss"),
      to_timestamp(eventTimeText, "yyyy-MM-dd")
    )

    val selectedArticles = rawArticles.select(
      trim(col("id")).as("id"),
      trim(col("url")).as("url"),
      trim(col("source")).as("source"),
      trim(col("title")).as("title"),
      parsedEventTime.as("event_time"),
      trim(col("story_id")).as("story_id")
    )

    val articlesWithIds = selectedArticles
      .filter(col("id").isNotNull && length(col("id")) > 0)
      .filter(col("story_id").isNotNull && length(col("story_id")) > 0)

    articlesWithIds.dropDuplicates("id")
  }

  private def aggregateStories(articles: DataFrame): DataFrame = {
    val storyCounts = articles.groupBy("story_id").agg(
      count(lit(1)).as("article_count"),
      countDistinct("source").as("source_count"),
      sort_array(collect_set("source")).as("sources"),
      sort_array(collect_set("url")).as("urls"),
      min("event_time").as("first_event_time"),
      max("event_time").as("latest_event_time"),
      first("title", ignoreNulls = true).as("example_title")
    )

    storyCounts.withColumn("is_duplicate_story", col("article_count") > 1)
  }

  private def writeDashboardFiles(
    articles: DataFrame,
    stories: DataFrame,
    topStories: DataFrame,
    outputDir: String
  ): Unit = {
    val dir = Paths.get(outputDir)
    val totalArticles = articles.count()
    val totalStories = stories.count()
    val duplicateStories = stories.filter(col("article_count") > 1).count()
    val uniqueSources = articles
      .select("source")
      .where(col("source").isNotNull && length(col("source")) > 0)
      .distinct()
      .count()

    val summaryJson =
      s"""{"total_articles":$totalArticles,"total_stories":$totalStories,"duplicate_stories":$duplicateStories,"unique_sources":$uniqueSources}"""

    val topStoriesJson = topStories.toJSON.collect().mkString("[", ",", "]")
    val allStoriesJson = stories
      .orderBy(desc("article_count"), desc("latest_event_time"))
      .toJSON
      .collect()
      .mkString("[", ",", "]")

    Files.write(dir.resolve("summary.json"), summaryJson.getBytes(StandardCharsets.UTF_8))
    Files.write(dir.resolve("top_stories.json"), topStoriesJson.getBytes(StandardCharsets.UTF_8))
    Files.write(dir.resolve("all_stories.json"), allStoriesJson.getBytes(StandardCharsets.UTF_8))
  }

  private def writeMongoDocuments(stories: DataFrame, mongoUri: String): Unit = {
    stories.write
      .format("mongodb")
      .mode("overwrite")
      .option("connection.uri", mongoUri)
      .option("database", "news_detector")
      .option("collection", "story_clusters")
      .save()
  }
}
