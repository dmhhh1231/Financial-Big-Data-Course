import org.apache.spark.{SparkConf, SparkContext}

object Task1_3 {

  def main(args: Array[String]): Unit = {

    require(args.length == 2,
      "Usage: Task1_3 <inputPath> <outputPath>")

    val inputPath = args(0)
    val outputPath = args(1)

    // 初始化 SparkContext
    val conf = new SparkConf()
      .setAppName("Task1_3_ActiveCustomerAnalysis")

    val sc = new SparkContext(conf)
    sc.setLogLevel("WARN")

    try {
      // 1. 读取任务1.1的合并结果
      val dataRDD = sc.textFile(inputPath)

      // 2. 判定每位客户是否为活跃客户
      val activeRDD = dataRDD.map { line =>
        val fields = line.split("\t", -1)

        val orgNum = fields(1)
        val productCnt = fields(6).toInt
        val drCnt = fields(18).toLong
        val crCnt = fields(20).toLong

        val isActive =
          drCnt + crCnt >= 1 && productCnt >= 2

        val activeCount = if (isActive) 1L else 0L

        (orgNum, (activeCount, 1L))
      }

      // 3. 按开户机构聚合统计
      val statsRDD = activeRDD.reduceByKey { (a, b) =>
        (
          a._1 + b._1,
          a._2 + b._2
        )
      }

      // 4. 按活跃占比降序排列
      // 占比相同时按机构编号升序排列
      val sortedRDD = statsRDD.sortBy {
        case (orgNum, (activeCount, totalCount)) =>
          (-activeCount.toDouble / totalCount, orgNum)
      }

      // 5. 转换为实验要求的输出格式
      val resultRDD = sortedRDD.map {
        case (orgNum, (activeCount, totalCount)) =>

          val activeRate =
            (BigDecimal(activeCount) * 100 /
              BigDecimal(totalCount))
              .setScale(2, BigDecimal.RoundingMode.HALF_UP)

          val rateStr = activeRate.bigDecimal.toPlainString

          s"$orgNum\t$activeCount\t$totalCount\t$rateStr%"
      }.cache()

      // 6. 统计机构数量并保存结果
      val orgCount = resultRDD.count()

      resultRDD.saveAsTextFile(outputPath)

      println("========== Task 1.3 ==========")
      println(s"Total organizations: $orgCount")
      println(s"Output path: $outputPath")
      println("Task 1.3 completed successfully.")

      resultRDD.unpersist()

    } finally {
      sc.stop()
    }
  }
}