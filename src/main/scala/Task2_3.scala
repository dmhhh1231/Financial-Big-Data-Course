import org.apache.spark.sql.SparkSession

object Task2_3 {

  def main(args: Array[String]): Unit = {

    require(args.length == 2,
      "Usage: Task2_3 <inputPath> <outputPath>")

    val inputPath = args(0)
    val outputPath = args(1)

    // 1. 初始化 SparkSession
    val spark = SparkSession.builder()
      .appName("Task2_3_CustomerQualityAnalysis")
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

      // 3. 读取任务1.1的合并结果
      val customerDF = spark.read
        .option("header", "false")
        .option("sep", "\t")
        .schema(schema)
        .csv(inputPath)

      // 4. 注册SQL临时视图
      customerDF.createOrReplaceTempView("customers")

      // 5. 使用Spark SQL进行分档及聚合统计
      val resultDF = spark.sql(
        """
          |WITH typed_customers AS (
          |    SELECT
          |        CAST(CUST_PRODUCT_CNT AS INT) AS product_cnt,
          |        CAST(bad_good AS INT) AS bad_label,
          |        CAST(CUST_AUM AS DECIMAL(20, 2)) AS aum,
          |        CAST(CUST_ACCOUNT_OPEN_CNT AS BIGINT) AS open_cnt,
          |        CAST(CUST_ACCOUNT_LOST_CNT AS BIGINT) AS lost_cnt
          |    FROM customers
          |),
          |classified_customers AS (
          |    SELECT
          |        CASE
          |            WHEN product_cnt BETWEEN 0 AND 1 THEN '0-1'
          |            WHEN product_cnt BETWEEN 2 AND 3 THEN '2-3'
          |            WHEN product_cnt BETWEEN 4 AND 5 THEN '4-5'
          |            WHEN product_cnt BETWEEN 6 AND 8 THEN '6-8'
          |            WHEN product_cnt BETWEEN 9 AND 16 THEN '9-16'
          |            ELSE 'OTHER'
          |        END AS product_band,
          |        bad_label,
          |        aum,
          |        CASE
          |            WHEN open_cnt = 0 THEN 0.0
          |            ELSE CAST(lost_cnt AS DOUBLE) / open_cnt
          |        END AS loss_rate
          |    FROM typed_customers
          |)
          |SELECT
          |    product_band,
          |    COUNT(*) AS customer_count,
          |    CAST(ROUND(
          |        100.0 * SUM(
          |            CASE WHEN bad_label = 1 THEN 1 ELSE 0 END
          |        ) / COUNT(*), 2
          |    ) AS DECIMAL(10, 2)) AS bad_rate,
          |    CAST(ROUND(
          |        AVG(aum), 2
          |    ) AS DECIMAL(20, 2)) AS avg_aum,
          |    CAST(ROUND(
          |        AVG(loss_rate) * 100, 2
          |    ) AS DECIMAL(10, 2)) AS avg_loss_rate
          |FROM classified_customers
          |GROUP BY product_band
          |ORDER BY product_band ASC
          |""".stripMargin
      ).coalesce(1)
        .sortWithinPartitions("product_band")
        .cache()

      // 6. 检查分档结果
      val actualBands = resultDF
        .select("product_band")
        .as[String]
        .collect()
        .toSet

      val expectedBands = Set(
        "0-1", "2-3", "4-5", "6-8", "9-16"
      )

      require(
        actualBands == expectedBands,
        s"Unexpected product bands: $actualBands"
      )

      // 7. 展示统计结果
      println("========== Task 2.3 ==========")

      resultDF.show(5, truncate = false)

      // 8. 转换为实验要求的输出格式
      val result = resultDF.map { row =>
        val band = row.getString(0)
        val count = row.getLong(1)
        val badRate = row.getDecimal(2).toPlainString
        val avgAum = row.getDecimal(3).toPlainString
        val avgLossRate = row.getDecimal(4).toPlainString

        s"$band\t$count\t$badRate%\t$avgAum\t$avgLossRate%"
      }

      // 9. 保存结果至HDFS
      result.write.text(outputPath)

      println(s"Total product bands: ${actualBands.size}")
      println(s"Output path: $outputPath")
      println("Task 2.3 completed successfully.")

      resultDF.unpersist()

    } finally {
      spark.stop()
    }
  }
}