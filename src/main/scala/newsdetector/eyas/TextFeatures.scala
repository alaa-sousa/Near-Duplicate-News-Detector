package newsdetector.eyas

import newsdetector.common._
import org.apache.spark.ml.feature.{HashingTF, MinHashLSH, MinHashLSHModel, NGram, RegexTokenizer, StopWordsRemover}
import org.apache.spark.ml.linalg.Vectors
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object TextFeatures {
  val numFeatures: Int = 1 << 18

  def addFeatures(articles: DataFrame, shingleSize: Int): DataFrame = {
    val cleaned = articles.withColumn("clean_title",
      trim(regexp_replace(regexp_replace(lower(col("title")), "[^\\p{L}\\p{N}]+", " "), "\\s+", " ")))

    val tokenizer = new RegexTokenizer()
      .setInputCol("clean_title")
      .setOutputCol("all_words")
      .setPattern("\\s+")
      .setMinTokenLength(2)

    val stopWords = new StopWordsRemover()
      .setInputCol("all_words")
      .setOutputCol("words")

    val ngram = new NGram()
      .setN(shingleSize)
      .setInputCol("words")
      .setOutputCol("ngrams")

    var df = tokenizer.transform(cleaned)
    df = stopWords.transform(df)
    df = ngram.transform(df)

    df = df.withColumn("shingles",
      when(size(col("ngrams")) === 0, array(concat_ws(" ", col("words"))))
        .otherwise(col("ngrams")))

    df = df.filter(size(col("words")) > 0)

    val hashingTF = new HashingTF()
      .setInputCol("shingles")
      .setOutputCol("features")
      .setNumFeatures(numFeatures)
      .setBinary(true)

    hashingTF.transform(df).drop("all_words", "ngrams")
  }

  def buildLshModel(spark: SparkSession, numHashTables: Int): MinHashLSHModel = {
    import spark.implicits._
    val dummy = Seq(Tuple1(Vectors.sparse(numFeatures, Array(0), Array(1.0)))).toDF("features")

    new MinHashLSH()
      .setNumHashTables(numHashTables)
      .setInputCol("features")
      .setOutputCol("hashes")
      .setSeed(42)
      .fit(dummy)
  }
}
