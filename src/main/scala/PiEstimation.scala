import org.apache.spark.sql.SparkSession

object PiEstimation {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("Pi Estimations")
      .master("local[*]")
      .getOrCreate()

    // Get SparkContext from SparkSession
    val sc = spark.sparkContext

    val points = 1 to 10000000
    val pointsRDD = sc.parallelize(points)
    val rnd = scala.util.Random
    val xyRDD = pointsRDD.map(points=>(rnd.nextDouble(), rnd.nextDouble()))
    val distancesRDD = xyRDD.map(x=>Math.sqrt(x._1 * x._1 + x._2 * x._2))

    val ac = distancesRDD.filter(x=>x<=1).count() // النقاط الي جوا الربع
    val as = distancesRDD.count()

    println(4.0 * ac / as)

    spark.stop()
  }

}
