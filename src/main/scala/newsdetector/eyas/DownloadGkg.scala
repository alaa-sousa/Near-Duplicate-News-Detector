package newsdetector.eyas

import newsdetector.common._
import java.io.{File, FileOutputStream}
import java.net.URI
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import java.util.zip.ZipInputStream

object DownloadGkg {
  def main(args: Array[String]): Unit = {
    val day = Config.get(args, "day", "2026-11-29")
    val hours = Config.getInt(args, "hours", 24)
    val outDir = Config.get(args, "output", "data/raw")
    val baseUrl = Config.get(args, "url", "https://data.gdeltproject.org/gdeltv2/")

    new File(outDir).mkdirs()

    val start = LocalDateTime.parse(day + "T00:00:00")
    val format = DateTimeFormatter.ofPattern("yyyyMMddHHmmss")
    val filesNeeded = hours * 4

    for (i <- 0 until filesNeeded) {
      val stamp = start.plusMinutes(15L * i).format(format)
      val target = new File(outDir, stamp + ".gkg.csv")

      if (target.exists()) {
        println("already have " + stamp)
      } else {
        try {
          downloadAndUnzip(baseUrl + stamp + ".gkg.csv.zip", outDir)
          println("downloaded " + stamp)
        } catch {
          case e: Exception => println("skip " + stamp + " -> " + e.getMessage)
        }
      }
    }

    println("done, files are in " + outDir)
  }

  def downloadAndUnzip(url: String, outDir: String): Unit = {
    val connection = URI.create(url).toURL.openConnection()
    connection.setConnectTimeout(30000)
    connection.setReadTimeout(60000)

    val zip = new ZipInputStream(connection.getInputStream)
    try {
      var entry = zip.getNextEntry
      if (entry == null) throw new Exception("not a zip file, check the url")
      while (entry != null) {
        val out = new FileOutputStream(new File(outDir, entry.getName))
        try zip.transferTo(out)
        finally out.close()
        entry = zip.getNextEntry
      }
    } finally {
      zip.close()
    }
  }
}
