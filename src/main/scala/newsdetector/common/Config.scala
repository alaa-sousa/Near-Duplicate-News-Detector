package newsdetector.common

object Config {
  def get(args: Array[String], key: String, default: String): String = {
    val found = args.find(arg => arg.startsWith(key + "="))
    found match {
      case Some(arg) => arg.substring(key.length + 1)
      case None => default
    }
  }

  def getInt(args: Array[String], key: String, default: Int): Int =
    get(args, key, default.toString).toInt

  def getDouble(args: Array[String], key: String, default: Double): Double =
    get(args, key, default.toString).toDouble
}
