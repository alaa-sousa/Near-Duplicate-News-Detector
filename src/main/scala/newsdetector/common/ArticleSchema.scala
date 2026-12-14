package newsdetector.common

import org.apache.spark.sql.types._

object ArticleSchema {
  val schema: StructType = StructType(Seq(
    StructField("id", StringType),
    StructField("url", StringType),
    StructField("source", StringType),
    StructField("title", StringType),
    StructField("published", StringType),
    StructField("event_time", StringType, true),
    StructField("eventID", StringType),
    StructField("timestamp", StringType)
  ))
}
