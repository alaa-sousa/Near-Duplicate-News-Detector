package newsdetector.eyas

import newsdetector.common._
import org.apache.commons.text.StringEscapeUtils
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object PrepareGkgData {
  def main(args: Array[String]): Unit = {
    val input = Config.get(args, "input", "data/raw")
    val output = Config.get(args, "output", "data/articles")

    val spark = SparkSession.builder()
      .appName("PrepareGkgData")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    val unescape = udf((s: String) => if (s == null) null else StringEscapeUtils.unescapeHtml4(s))

    val raw = spark.read
      .option("sep", "\t")
      .option("quote", "\u0000")
      .option("header", "false")
      .csv(input)

    val articles = raw.select(
        col("_c0").as("id"),
        col("_c4").as("url"),
        col("_c3").as("source"),
        unescape(regexp_extract(col("_c26"), "<PAGE_TITLE>(.*?)</PAGE_TITLE>", 1)).as("title"),
        date_format(to_timestamp(col("_c1"), "yyyyMMddHHmmss"), "yyyy-MM-dd HH:mm:ss").as("published"))
      .withColumn("title", trim(col("title")))
      .withColumn("title", regexp_replace(col("title"), "\\s+[|\u2013\u2014]\\s+[^|\u2013\u2014]{1,60}$", ""))
      .withColumn("title", regexp_replace(col("title"), "\\s+-\\s+[^-]{1,40}$", ""))
      .filter(col("url").startsWith("http"))
      .filter(length(col("title")) >= 20)
      .dropDuplicates("url")

    val total = articles.count()
    println(s"Articles with a usable title: $total")

    articles.coalesce(1).write.mode("overwrite").json(output)
    println(s"Saved to $output")

    spark.stop()
  }
}
