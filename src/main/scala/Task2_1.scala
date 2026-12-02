import org.apache.spark.sql.SparkSession

object Task2_1 {

  def main(args: Array[String]): Unit = {

    require(args.length == 2,
      "Usage: Task2_1 <inputPath> <outputPath>")

    val inputPath = args(0)
    val outputPath = args(1)

    // 1. 初始化 SparkSession
    val spark = SparkSession.builder()
      .appName("Task2_1_AverageAUMRanking")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    import spark.implicits._

    try {
      // 2. 定义合并文件的21个字段
      val columns = Seq(
        "CUST_ID",
        "OPEN_ORG_NUM",
        "IDF_TYP_CD",
        "GENDER",
        "bad_good",
        "CUST_ACCOUNT_CNT",
        "CUST_PRODUCT_CNT",
        "CUST_TENURE_MONTHS",
        "CUST_ACCOUNT_OPEN_CNT",
        "CUST_ACCOUNT_LOST_CNT",
        "CUST_AUM",
        "CUST_ASSET_AMT",
        "CUST_DEBT_AMT",
        "CUST_SAVING_AMT",
        "CUST_FINA_AMT",
        "CUST_FOND_AMT",
        "CUST_NADEBT_AMT",
        "DR_AMT",
        "DR_CNT",
        "CR_AMT",
        "CR_CNT"
      )

      val schema = columns
        .map(name => s"$name STRING")
        .mkString(", ")

      // 3. 读取任务1.1生成的合并文件
      val customerDF = spark.read
        .option("header", "false")
        .option("sep", "\t")
        .schema(schema)
        .csv(inputPath)

      // 4. 注册SQL临时视图
      customerDF.createOrReplaceTempView("customers")

      // 5. 执行Spark SQL查询
      val resultDF = spark.sql(
        """
          |SELECT
          |    OPEN_ORG_NUM,
          |    COUNT(*) AS customer_count,
          |    AVG(CAST(CUST_AUM AS DECIMAL(20, 2))) AS avg_aum
          |FROM customers
          |GROUP BY OPEN_ORG_NUM
          |HAVING COUNT(*) >= 100
          |ORDER BY avg_aum DESC, OPEN_ORG_NUM ASC
          |LIMIT 10
          |""".stripMargin
      ).cache()

      // 6. 在终端展示查询结果
      println("========== Task 2.1 ==========")

      resultDF.show(10, truncate = false)

      // 7. 转换为实验要求的输出格式
      val result = resultDF.coalesce(1).map { row =>
        val orgNum = row.getString(0)
        val customerCount = row.getLong(1)

        val avgAum = row.getDecimal(2)
          .setScale(2, java.math.RoundingMode.HALF_UP)
          .toPlainString

        s"$orgNum\t$customerCount\t$avgAum"
      }

      // 8. 保存结果至HDFS
      result.write.text(outputPath)

      println(s"Output path: $outputPath")
      println("Task 2.1 completed successfully.")

      resultDF.unpersist()

    } finally {
      spark.stop()
    }
  }
}