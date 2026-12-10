package newsdetector.eyas

import newsdetector.common._
import org.apache.hadoop.fs.Path
import org.apache.spark.ml.feature.MinHashLSHModel
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SparkSession}

class DuplicateFinder(spark: SparkSession, model: MinHashLSHModel, outputDir: String,
                      shingleSize: Int, threshold: Double, historyHours: Int) {

  val historyPath = outputDir + "/history"
  val pairsPath = outputDir + "/duplicates"

  def processBatch(batch: DataFrame, batchId: Long): Unit = {
    if (batch.isEmpty) return

    val features = TextFeatures.addFeatures(batch, shingleSize)
    val current = model.transform(features)
      .select("id", "url", "source", "title", "event_time", "features", "hashes")
      .cache()

    val history = loadHistory(current)

    val historyMatches = if (history == null) emptyMatches() else {
      model.approxSimilarityJoin(current, history, threshold, "distance")
        .select(
          col("datasetA.id").as("id"),
          col("datasetB.id").as("matched_id"),
          col("datasetB.story_id").as("matched_story"),
          col("distance"))
    }

    val bestOld = Window.partitionBy("id").orderBy(col("distance"), col("matched_id"))
    val fromHistory = historyMatches
      .withColumn("rank", row_number().over(bestOld))
      .filter(col("rank") === 1)
      .select(col("id"), col("matched_story").as("history_story"))

    val batchMatches = model.approxSimilarityJoin(current, current, threshold, "distance")
      .filter(col("datasetA.id") =!= col("datasetB.id"))
      .filter(col("datasetB.event_time") < col("datasetA.event_time") ||
        (col("datasetB.event_time") === col("datasetA.event_time") && col("datasetB.id") < col("datasetA.id")))
      .select(
        col("datasetA.id").as("id"),
        col("datasetB.id").as("matched_id"),
        col("distance"))

    val earlierStory = fromHistory.select(col("id").as("matched_id"), col("history_story").as("matched_story"))
    val bestNew = Window.partitionBy("id").orderBy(col("distance"), col("matched_id"))
    val fromBatch = batchMatches
      .join(earlierStory, Seq("matched_id"), "left")
      .withColumn("matched_story", coalesce(col("matched_story"), col("matched_id")))
      .withColumn("rank", row_number().over(bestNew))
      .filter(col("rank") === 1)
      .select(col("id"), col("matched_story").as("batch_story"))

    val result = current
      .join(fromHistory, Seq("id"), "left")
      .join(fromBatch, Seq("id"), "left")
      .withColumn("story_id", coalesce(col("history_story"), col("batch_story"), col("id")))
      .drop("history_story", "batch_story")
      .withColumn("batch_id", lit(batchId))
      .cache()

    val pairs = historyMatches.select("id", "matched_id", "distance")
      .union(batchMatches)
      .withColumn("batch_id", lit(batchId))
      .cache()

    val total = result.count()
    val duplicates = result.filter(col("story_id") =!= col("id")).count()
    pairs.count()

    result.write.mode("append").parquet(historyPath)
    pairs.write.mode("append").parquet(pairsPath)

    println(s"batch $batchId: $total articles, $duplicates near-duplicates of an earlier story")
    result.filter(col("story_id") =!= col("id"))
      .select("story_id", "source", "title")
      .show(10, truncate = 70)

    current.unpersist(); result.unpersist(); pairs.unpersist()
  }

  def loadHistory(current: DataFrame): DataFrame = {
    val fs = new Path(historyPath).getFileSystem(spark.sparkContext.hadoopConfiguration)
    if (!fs.exists(new Path(historyPath))) return null

    val newest = current.agg(max("event_time")).first().getTimestamp(0)
    val oldest = new java.sql.Timestamp(newest.getTime - historyHours * 3600L * 1000L)

    spark.read.parquet(historyPath)
      .filter(col("event_time") >= lit(oldest))
      .select("id", "event_time", "story_id", "features", "hashes")
  }

  def emptyMatches(): DataFrame = {
    import spark.implicits._
    Seq.empty[(String, String, String, Double)].toDF("id", "matched_id", "matched_story", "distance")
  }
}
