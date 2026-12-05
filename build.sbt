ThisBuild / version := "0.1.0-SNAPSHOT"

ThisBuild / scalaVersion := "2.13.18"

lazy val root = (project in file("."))
  .settings(
    name := "near-duplicate-news-detector",
    libraryDependencies ++= Seq(
      "org.apache.kafka" % "kafka-clients" % "3.6.0",
      "com.typesafe.play" %% "play-json" % "2.10.3",
      "org.jsoup" % "jsoup" % "1.16.1"
    )
  )
