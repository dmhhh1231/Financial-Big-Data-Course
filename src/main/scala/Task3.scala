import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.ml.classification.LogisticRegression
import org.apache.spark.ml.linalg.Vector
import org.apache.spark.mllib.evaluation.BinaryClassificationMetrics
import org.apache.spark.rdd.RDD

object Task3 {

  // 按原始曲线顺序保存坐标
  def saveCurve(
      curve: RDD[(Double, Double)],
      path: String
  ): Unit = {

    curve.zipWithIndex()
      .map {
        case ((x, y), index) =>
          (index, s"$x,$y")
      }
      .sortByKey(ascending = true, numPartitions = 1)
      .values
      .saveAsTextFile(path)
  }

  def main(args: Array[String]): Unit = {

    require(args.length == 2,
      "Usage: Task3 <inputPath> <outputPath>")

    val inputPath = args(0)
    val outputPath = args(1)
    val randomSeed = 42L

    // 1. 初始化 SparkSession
    val spark = SparkSession.builder()
      .appName("Task3_CustomerRiskClassification")
      .config("spark.sql.shuffle.partitions", "4")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      // 2. 定义合并数据的21个字段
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

      val rawDF = spark.read
        .option("header", "false")
        .option("sep", "\t")
        .option("mode", "FAILFAST")
        .schema(schema)
        .csv(inputPath)

      val rawCount = rawDF.count()

      // 3. 选择14项数值特征
      // 排除常量列 CUST_TENURE_MONTHS
      // 排除重复列 CUST_ASSET_AMT
      // 保留 CUST_AUM

      val featureCols = Array(
        "CUST_ACCOUNT_CNT",
        "CUST_PRODUCT_CNT",
        "CUST_ACCOUNT_OPEN_CNT",
        "CUST_ACCOUNT_LOST_CNT",
        "CUST_AUM",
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

      // 4. 数据类型转换
      val selectedCols = Seq(
        col("CUST_ID"),
        col("bad_good").cast("double").as("label")
      ) ++ featureCols.map { name =>
        col(name).cast("double").as(name)
      }

      val typedDF = rawDF.select(selectedCols: _*)

      // 5. 数据清洗
      // 删除缺失值、非法标签及异常数值

      val validFeatures = featureCols.map { name =>
        (col(name) >= 0.0) &&
          (col(name) < Double.PositiveInfinity)
      }.reduce(_ && _)

      val cleanedDF = typedDF.na.drop()
        .filter(length(trim(col("CUST_ID"))) > 0)
        .filter(col("label").isin(0.0, 1.0))
        .filter(validFeatures)

      // 6. 对数变换
      // log1p(x) = ln(1 + x)
      // 减弱极端数值的影响

      val transformedDF = featureCols.foldLeft(cleanedDF) {
        (df, name) =>
          df.withColumn(name, log1p(col(name)))
      }

      // 7. 使用 Spark ML VectorAssembler
      // 将14项数值特征组装为特征向量

      val assembler = new VectorAssembler()
        .setInputCols(featureCols)
        .setOutputCol("features")

      val dataset = assembler.transform(transformedDF)
        .select("CUST_ID", "label", "features")
        .repartition(4, col("CUST_ID"))
        .sortWithinPartitions("CUST_ID")
        .cache()

      val cleanCount = dataset.count()

      require(cleanCount > 0, "No valid customer records")

      println("========== Data Preparation ==========")
      println(s"Original records: $rawCount")
      println(s"Cleaned records: $cleanCount")
      println(s"Removed records: ${rawCount - cleanCount}")
      println(s"Number of features: ${featureCols.length}")

      // 8. 按7:3划分训练集与测试集
      // 固定随机种子，保证实验可复现

      val Array(trainData, testData) = dataset.randomSplit(
        Array(0.7, 0.3),
        randomSeed
      )

      val train = trainData.cache()
      val test = testData.cache()

      val trainCount = train.count()
      val testCount = test.count()

      dataset.unpersist()

      require(
        trainCount + testCount == cleanCount,
        "Invalid train/test split"
      )

      require(
        trainCount > 0 && testCount > 0,
        "Training and test sets must not be empty"
      )

      // 9. 处理类别不平衡
      // 仅根据训练集计算类别权重

      val trainPos = train
        .filter(col("label") === 1.0)
        .count()

      val trainNeg = trainCount - trainPos

      require(
        trainPos > 0 && trainNeg > 0,
        "Training data must contain both classes"
      )

      val positiveWeight =
        trainNeg.toDouble / trainPos.toDouble

      val weightedTrain = train.withColumn(
        "classWeight",
        when(col("label") === 1.0, lit(positiveWeight))
          .otherwise(lit(1.0))
      )

      println("========== Train/Test Split ==========")
      println(s"Random seed: $randomSeed")
      println(s"Training records: $trainCount")
      println(s"Test records: $testCount")
      println(s"Training negative samples: $trainNeg")
      println(s"Training positive samples: $trainPos")
      println(f"Positive class weight: $positiveWeight%.6f")

      // 10. 创建 Spark MLlib 逻辑回归模型

      val lr = new LogisticRegression()
        .setFeaturesCol("features")
        .setLabelCol("label")
        .setWeightCol("classWeight")
        .setFamily("binomial")
        .setMaxIter(100)
        .setRegParam(0.01)
        .setElasticNetParam(0.0)
        .setStandardization(true)
        .setThreshold(0.5)

      // 11. 训练模型

      val model = lr.fit(weightedTrain)

      train.unpersist()

      println("========== Model Training ==========")
      println("Model: Weighted Logistic Regression")
      println(s"Iterations: ${model.summary.totalIterations}")
      println("Model training completed.")

      // 12. 在测试集上执行预测

      val predictions = model.transform(test)
        .select(
          "CUST_ID",
          "label",
          "prediction",
          "rawPrediction"
        )
        .cache()

      val predictionCount = predictions.count()

      test.unpersist()

      require(
        predictionCount == testCount,
        "Prediction count does not match test count"
      )

      // 13. 统计混淆矩阵

      val confusionCounts = predictions
        .groupBy("label", "prediction")
        .count()
        .collect()
        .map { row =>
          val actual = row.getDouble(0).toInt
          val predicted = row.getDouble(1).toInt

          ((actual, predicted), row.getLong(2))
        }
        .toMap

      val tp = confusionCounts.getOrElse((1, 1), 0L)
      val tn = confusionCounts.getOrElse((0, 0), 0L)
      val fp = confusionCounts.getOrElse((0, 1), 0L)
      val fn = confusionCounts.getOrElse((1, 0), 0L)

      require(
        tp + tn + fp + fn == testCount,
        "Invalid confusion matrix"
      )

      require(
        tp + fn > 0 && tn + fp > 0,
        "Test data must contain both classes"
      )

      // 14. 计算 Precision、Recall、Accuracy、F1

      val precision =
        if (tp + fp == 0) 0.0
        else tp.toDouble / (tp + fp)

      val recall =
        if (tp + fn == 0) 0.0
        else tp.toDouble / (tp + fn)

      val accuracy =
        (tp + tn).toDouble / testCount

      val f1 =
        if (precision + recall == 0.0) 0.0
        else 2 * precision * recall /
          (precision + recall)

      val testPositiveRate =
        (tp + fn).toDouble / testCount

      // 15. 使用 Spark MLlib 计算 AUC
      // 提取正类的连续预测分数，而不是0/1预测标签

      val scoreAndLabels = predictions
        .select("rawPrediction", "label")
        .rdd.map { row =>

          val score = row.getAs[Vector](0)(1)
          val label = row.getDouble(1)

          (score, label)
        }

      // numBins = 0 表示不进行曲线下采样
      val curveMetrics = new BinaryClassificationMetrics(
        scoreAndLabels,
        0
      )

      val rocAuc = curveMetrics.areaUnderROC()
      val prAuc = curveMetrics.areaUnderPR()

      // 16. 输出模型评价指标

      println("========== Task 3 Evaluation ==========")

      println(s"Random seed: $randomSeed")
      println(s"Training records: $trainCount")
      println(s"Test records: $testCount")

      println(s"Test negative samples: ${tn + fp}")
      println(s"Test positive samples: ${tp + fn}")

      println(f"Test positive rate: $testPositiveRate%.6f")

      println(f"ROC-AUC: $rocAuc%.6f")
      println(f"PR-AUC: $prAuc%.6f")

      println(s"TP: $tp")
      println(s"TN: $tn")
      println(s"FP: $fp")
      println(s"FN: $fn")

      println(f"Precision: $precision%.6f")
      println(f"Recall: $recall%.6f")
      println(f"Accuracy: $accuracy%.6f")
      println(f"F1-score: $f1%.6f")

      // 17. 导出 ROC 曲线坐标
      // CSV格式：FPR,TPR

      val rocPath = outputPath + "_roc"

      saveCurve(
        curveMetrics.roc(),
        rocPath
      )

      println(s"ROC curve output: $rocPath")

      // 18. 导出 PR 曲线坐标
      // CSV格式：Recall,Precision

      val prPath = outputPath + "_pr"

      saveCurve(
        curveMetrics.pr(),
        prPath
      )

      println(s"PR curve output: $prPath")

      println("ROC and PR curve data exported successfully.")

      // 释放曲线计算使用的缓存
      curveMetrics.unpersist()

      // 19. 展示部分测试集预测结果

      val resultDF = predictions.select(
        col("CUST_ID"),
        col("prediction").cast("int").as("prediction"),
        col("label").cast("int").as("actual")
      )

      println("========== Prediction Results ==========")

      resultDF.show(20, truncate = false)

      // 20. 按实验要求保存预测结果
      // 格式：客户号 预测结果 实际结果

      val result = resultDF
        .coalesce(1)
        .sortWithinPartitions("CUST_ID")
        .select(
          concat_ws(
            "\t",
            col("CUST_ID"),
            col("prediction").cast("string"),
            col("actual").cast("string")
          ).as("value")
        )

      result.write.text(outputPath)

      println("========== Task 3 Summary ==========")
      println(s"Prediction records: $predictionCount")
      println(s"Output path: $outputPath")
      println(s"ROC curve path: $rocPath")
      println(s"PR curve path: $prPath")
      println("Task 3 completed successfully.")

      predictions.unpersist()

    } finally {
      spark.stop()
    }
  }
}