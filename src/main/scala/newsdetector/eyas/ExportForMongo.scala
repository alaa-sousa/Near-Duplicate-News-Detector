package newsdetector.eyas

import newsdetector.common._
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object ExportForMongo {
  def main(args: Array[String]): Unit = {
    val input = Config.get(args, "input", "output/history")
    val output = Config.get(args, "output", "output/stories_csv")

    val spark = SparkSession.builder()
      .appName("ExportForMongo")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    val articles = spark.read.parquet(input)
      .select(
        col("id"),
        col("url"),
        col("source"),
        col("title"),
        date_format(col("event_time"), "yyyy-MM-dd HH:mm:ss").as("event_time"),
        col("story_id"))
      .dropDuplicates("id")

    val total = articles.count()
    val stories = articles.select("story_id").distinct().count()

    articles.coalesce(1).write.mode("overwrite").option("header", "true").csv(output)

    println(s"$total articles in $stories stories saved to $output")
    spark.stop()
  }
}
