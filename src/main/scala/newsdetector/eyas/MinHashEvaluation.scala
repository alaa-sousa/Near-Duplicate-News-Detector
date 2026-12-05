package newsdetector.eyas

import newsdetector.common._
import org.apache.spark.ml.linalg.Vector
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object MinHashEvaluation {
  def main(args: Array[String]): Unit = {
    val input = Config.get(args, "input", "data/articles")
    val output = Config.get(args, "output", "output/evaluation")
    val sampleSize = Config.getInt(args, "sample", 3000)
    val shingleSize = Config.getInt(args, "shingle", 2)
    val threshold = Config.getDouble(args, "threshold", 0.5)
    val uniqueTitles = Config.get(args, "unique", "false") == "true"
    val tableList = Config.get(args, "tables", "1,2,3,5,10,20").split(",").map(_.trim.toInt)

    val spark = SparkSession.builder()
      .appName("MinHashEvaluation")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._

    var all = spark.read.json(input).select("id", "source", "title")
    if (uniqueTitles) all = all.dropDuplicates("title")
    val articles = all
      .orderBy(rand(7))
      .limit(sampleSize)

    val data = TextFeatures.addFeatures(articles, shingleSize)
      .withColumn("shingle_set", array_distinct(col("shingles")))
      .cache()
    val n = data.count()
    println(s"Articles in sample: $n (shingle size = $shingleSize, distance threshold = $threshold)")

    val a = data.select(col("id").as("id_a"), col("shingle_set").as("set_a"))
    val b = data.select(col("id").as("id_b"), col("shingle_set").as("set_b"))

    val start = System.nanoTime()
    val allPairs = a.crossJoin(b)
      .filter(col("id_a") < col("id_b"))
      .withColumn("exact_sim",
        size(array_intersect(col("set_a"), col("set_b"))).cast("double") /
          size(array_union(col("set_a"), col("set_b"))))

    val truth = allPairs
      .filter(lit(1.0) - col("exact_sim") < threshold)
      .select("id_a", "id_b", "exact_sim")
      .cache()
    val truthCount = truth.count()
    val exactSeconds = (System.nanoTime() - start) / 1e9

    val comparisons = n * (n - 1) / 2
    println(f"EXACT: compared $comparisons%,d pairs in $exactSeconds%.2f s -> $truthCount near-duplicate pairs")

    val randomPairs = allPairs.select("id_a", "id_b", "exact_sim").sample(0.001, 11).limit(5000)
    val errorPairs = truth.union(randomPairs).distinct().cache()
    errorPairs.count()

    val avgSetBytes = data
      .select(aggregate(col("shingle_set"), lit(0), (acc, s) => acc + length(s)).as("bytes"))
      .agg(avg("bytes")).first().getDouble(0)
    val avgShingles = data.agg(avg(size(col("shingle_set")))).first().getDouble(0)

    val estimateSim = udf((x: Seq[Vector], y: Seq[Vector]) => {
      var same = 0
      for (i <- x.indices) if (x(i)(0) == y(i)(0)) same += 1
      same.toDouble / x.length
    })

    val results = tableList.map { tables =>
      val model = TextFeatures.buildLshModel(spark, tables)

      val t0 = System.nanoTime()
      val hashed = model.transform(data).select("id", "features", "hashes").cache()
      val found = model.approxSimilarityJoin(hashed, hashed, threshold, "distance")
        .select(col("datasetA.id").as("id_a"), col("datasetB.id").as("id_b"))
        .filter(col("id_a") < col("id_b"))
        .cache()
      val foundCount = found.count()
      val lshSeconds = (System.nanoTime() - t0) / 1e9

      val truePositives = found.join(truth, Seq("id_a", "id_b")).count()
      val falseNegatives = truthCount - truePositives
      val falsePositives = foundCount - truePositives
      val recall = if (truthCount == 0) 1.0 else truePositives.toDouble / truthCount

      val sigA = hashed.select(col("id").as("id_a"), col("hashes").as("h_a"))
      val sigB = hashed.select(col("id").as("id_b"), col("hashes").as("h_b"))
      val meanError = errorPairs
        .join(sigA, "id_a").join(sigB, "id_b")
        .select(abs(estimateSim(col("h_a"), col("h_b")) - col("exact_sim")).as("err"))
        .agg(avg("err")).first().getDouble(0)

      val signatureBytes = tables * 8

      println(f"LSH tables=$tables%2d time=$lshSeconds%6.2f s found=$foundCount%6d TP=$truePositives%6d " +
        f"FN=$falseNegatives%5d FP=$falsePositives%4d recall=$recall%.3f meanEstErr=$meanError%.3f sig=${signatureBytes}B")

      hashed.unpersist(); found.unpersist()
      (tables, n, comparisons, exactSeconds, truthCount, lshSeconds, foundCount, truePositives,
        falseNegatives, falsePositives, recall, meanError, signatureBytes, avgSetBytes, avgShingles)
    }

    results.toSeq.toDF("hash_tables", "articles", "exact_pairs_compared", "exact_seconds", "exact_duplicate_pairs",
        "lsh_seconds", "lsh_pairs_found", "true_positives", "false_negatives", "false_positives", "recall",
        "mean_estimate_error", "signature_bytes", "avg_shingle_set_bytes", "avg_shingles_per_article")
      .coalesce(1).write.mode("overwrite").option("header", "true").csv(output)

    println(s"Results saved to $output")
    spark.stop()
  }
}
