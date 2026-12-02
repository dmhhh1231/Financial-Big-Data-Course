import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.col

object Task2_2 {

  def main(args: Array[String]): Unit = {

    require(args.length == 2,
      "Usage: Task2_2 <inputPath> <outputPath>")

    val inputPath = args(0)
    val outputPath = args(1)

    // 1. 初始化 SparkSession
    val spark = SparkSession.builder()
      .appName("Task2_2_Top3CustomersByIDType")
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

      // 5. 使用窗口函数计算分组内排名
      val resultDF = spark.sql(
        """
          |WITH ranked_customers AS (
          |    SELECT
          |        IDF_TYP_CD,
          |        CUST_ID,
          |        CAST(CUST_AUM AS DECIMAL(20, 2)) AS AUM,
          |        ROW_NUMBER() OVER (
          |            PARTITION BY IDF_TYP_CD
          |            ORDER BY
          |                CAST(CUST_AUM AS DECIMAL(20, 2)) DESC,
          |                CUST_ID ASC
          |        ) AS rn
          |    FROM customers
          |)
          |SELECT
          |    IDF_TYP_CD,
          |    CUST_ID,
          |    AUM
          |FROM ranked_customers
          |WHERE rn <= 3
          |ORDER BY IDF_TYP_CD ASC, rn ASC
          |""".stripMargin
      ).coalesce(1)
        .sortWithinPartitions(
          col("IDF_TYP_CD").asc,
          col("AUM").desc,
          col("CUST_ID").asc
        ).cache()

      // 6. 统计并展示查询结果
      val recordCount = resultDF.count()

      val typeCount = resultDF
        .select("IDF_TYP_CD")
        .distinct()
        .count()

      println("========== Task 2.2 ==========")

      resultDF.show(54, truncate = false)

      println(s"Total document types: $typeCount")
      println(s"Total records: $recordCount")

      // 7. 转换为实验要求的输出格式
      val result = resultDF.map { row =>
        val idType = row.getString(0)
        val custId = row.getString(1)

        val aum = row.getDecimal(2)
          .setScale(2, java.math.RoundingMode.HALF_UP)
          .toPlainString

        s"$idType\t$custId\t$aum"
      }

      // 8. 保存结果至HDFS
      result.write.text(outputPath)

      println(s"Output path: $outputPath")
      println("Task 2.2 completed successfully.")

      resultDF.unpersist()

    } finally {
      spark.stop()
    }
  }
}