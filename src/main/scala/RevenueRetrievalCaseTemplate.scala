import org.apache.spark.{SparkConf, SparkContext}

object RevenueRetrievalCaseTemplate {

  case class OrderItem(id: Int, orderId: Int, productId: Int, quantity: Int, totalPrice: Double, unitPrice: Double)

  def main(args: Array[String]): Unit = {

    val conf = new SparkConf()
      .setMaster("local[4]")
      .setAppName("Revenue Retrieval Case Template")

    val sc = new SparkContext(conf)
    sc.setLogLevel("ERROR")

    val orderItems = sc.textFile(args(0))
      .map(line => {
        val cols = line.split(",")
        OrderItem(
          id = cols(0).toInt,
          orderId = cols(1).toInt,
          productId = cols(2).toInt,
          quantity = cols(3).toInt,
          totalPrice = cols(4).toDouble,
          unitPrice = cols(5).toDouble
        )
      })

    val average_by_key = orderItems
      .map(oi => (oi.orderId, (oi.totalPrice, 1)))
      .reduceByKey((x, y) => (x._1 + y._1, x._2 + y._2))
      .mapValues(x => x._1 / x._2)
      .map(oi => oi._1 + "," + oi._2)

    average_by_key.collect().take(10).foreach(println)
  }
}
