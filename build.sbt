ThisBuild / version := "0.1.0-SNAPSHOT"

ThisBuild / scalaVersion := "2.13.18"

lazy val root = (project in file("."))
  .settings(
    name := "near-duplicate-news-detector"
  )

scalaVersion := "2.13.18"   // لو صار تعارض نزّلها لـ 2.13.12
val sparkV = "3.5.3"
libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-sql"            % sparkV,
  "org.apache.spark" %% "spark-mllib"          % sparkV,
  "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkV,
  "org.mongodb.spark" %% "mongo-spark-connector" % "10.4.0"
)
