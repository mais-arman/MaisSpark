import org.apache.spark.{SparkContext, SparkConf}

object WordCountApp {
  def main(args: Array[String]): Unit = {
    val sparkConf = new SparkConf()
      .setMaster("local[*]")
      .setAppName("Counting words")

    val sc = new SparkContext(sparkConf)
    sc.setLogLevel("ERROR")

    val rddContent = sc.textFile("data/bigFile.txt")
    println(s"Number of lines: ${rddContent.count()}") //Number of lines: 128457

    val rddContentTuples = rddContent
      .flatMap(sentence => sentence.split(" "))
      .map(word => (word, 1))
      .reduceByKey(_ + _)

    rddContentTuples.collect().take(5).foreach(x => {
      println(s"the word ${x._1} has occured ${x._2} times")
    })
  }
}
