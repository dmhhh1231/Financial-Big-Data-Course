import org.apache.spark.{SparkConf, SparkContext}

object Task1_2 {

  def main(args: Array[String]): Unit = {

    require(args.length == 2,
      "Usage: Task1_2 <inputPath> <outputPath>")

    val inputPath = args(0)
    val outputPath = args(1)

    // 初始化 SparkContext
    val conf = new SparkConf()
      .setAppName("Task1_2_OrganizationStatistics")

    val sc = new SparkContext(conf)
    sc.setLogLevel("WARN")

    try {
      // 1. 读取任务1.1的合并结果
      val dataRDD = sc.textFile(inputPath)

      // 2. 提取机构编号及需要统计的字段
      val orgRDD = dataRDD.map { line =>
        val fields = line.split("\t", -1)

        val orgNum = fields(1)
        val badGood = fields(4).toInt
        val asset = BigDecimal(fields(11))
        val debt = BigDecimal(fields(12))

        val badCount = if (badGood == 1) 1L else 0L

        (orgNum, (1L, asset, debt, badCount))
      }

      // 3. 按开户机构进行聚合统计
      val statsRDD = orgRDD.reduceByKey { (a, b) =>
        (
          a._1 + b._1,
          a._2 + b._2,
          a._3 + b._3,
          a._4 + b._4
        )
      }

      // 4. 按机构编号排序，并转换为指定输出格式
      val resultRDD = statsRDD.sortByKey().map {
        case (orgNum, (count, asset, debt, badCount)) =>

          val assetStr =
            asset.setScale(2, BigDecimal.RoundingMode.HALF_UP)
              .bigDecimal.toPlainString

          val debtStr =
            debt.setScale(2, BigDecimal.RoundingMode.HALF_UP)
              .bigDecimal.toPlainString

          s"$orgNum\t$count,$assetStr,$debtStr,$badCount"
      }.cache()

      // 5. 统计机构数量并保存结果
      val orgCount = resultRDD.count()

      resultRDD.saveAsTextFile(outputPath)

      println("========== Task 1.2 ==========")
      println(s"Total organizations: $orgCount")
      println(s"Output path: $outputPath")
      println("Task 1.2 completed successfully.")

      resultRDD.unpersist()

    } finally {
      sc.stop()
    }
  }
}