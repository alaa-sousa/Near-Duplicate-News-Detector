ThisBuild / version := "0.1.0-SNAPSHOT"

ThisBuild / scalaVersion := "2.13.16"

val sparkVersion = "4.0.1"

lazy val root = (project in file("."))
  .settings(
    name := "near-duplicate-news-detector",

    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-sql" % sparkVersion,
      "org.apache.spark" %% "spark-mllib" % sparkVersion,
      "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion,
      "org.apache.commons" % "commons-text" % "1.13.0",
      "com.typesafe.play" %% "play-json" % "2.10.3",
      "org.jsoup" % "jsoup" % "1.16.1",
      "org.mongodb.spark" %% "mongo-spark-connector" % "11.1.0"
    ),

    run / fork := true,

    run / javaOptions ++= Seq(
      "-Xmx4g",
      "--add-opens=java.base/java.lang=ALL-UNNAMED",
      "--add-opens=java.base/java.nio=ALL-UNNAMED",
      "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
      "--add-opens=java.base/java.util=ALL-UNNAMED",
      "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED"
    )
  )
