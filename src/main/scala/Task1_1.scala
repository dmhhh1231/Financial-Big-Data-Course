import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.rdd.RDD

object Task1_1 {

  def main(args: Array[String]): Unit = {

    require(args.length == 3,
      "Usage: Task1_1 <profilePath> <financePath> <outputPath>")

    val profilePath = args(0)
    val financePath = args(1)
    val outputPath = args(2)

    // 初始化 SparkContext
    val conf = new SparkConf()
      .setAppName("Task1_1_FileMerge")

    val sc = new SparkContext(conf)
    sc.setLogLevel("WARN")

    try {
      // 读取两个文件并构建键值对 RDD
      val profileRDD = readCSV(sc, profilePath, 10)
      val financeRDD = readCSV(sc, financePath, 12)

      // 根据 CUST_ID 进行内连接
      val joinedRDD = profileRDD.join(financeRDD)

      // 合并字段，使用制表符分隔
      val resultRDD = joinedRDD.map {
        case (custId, (profileFields, financeFields)) =>
          val fields =
            Array(custId) ++ profileFields ++ financeFields

          fields.mkString("\t")
      }.cache()

      // 统计并保存结果
      val count = resultRDD.count()

      resultRDD.saveAsTextFile(outputPath)

      println("========== Task 1.1 ==========")
      println(s"Total records: $count")
      println("Total fields: 21")
      println(s"Output path: $outputPath")
      println("Task 1.1 completed successfully.")

      resultRDD.unpersist()

    } finally {
      sc.stop()
    }
  }

  // 将 CSV 转换为 (CUST_ID, 其他字段)
  def readCSV(
      sc: SparkContext,
      path: String,
      expectedFields: Int
  ): RDD[(String, Array[String])] = {

    sc.textFile(path)
      .map(_.stripPrefix("\uFEFF"))
      .filter(line =>
        line.nonEmpty && !line.startsWith("CUST_ID,")
      )
      .map { line =>
        val fields = line.split(",", -1)

        require(
          fields.length == expectedFields,
          s"Invalid field count in $path: ${fields.length}"
        )

        (fields(0), fields.drop(1))
      }
  }
}