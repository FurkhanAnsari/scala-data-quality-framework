package com.furkhan.dataquality

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object Main {

  def main(args: Array[String]): Unit = {

    // ============================================================
    // CREATE SPARK SESSION
    // ============================================================

    val spark = SparkSession
      .builder()
      .appName("Scala Data Quality Framework")
      .master("local[*]")
      .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    println()
    println("====================================")
    println(" Scala Data Quality Framework")
    println("====================================")
    println(
      s"Spark version: ${spark.version}"
    )
    println()

    // ============================================================
    // INPUT FILE
    // ============================================================

    val inputPath = "data/encounters.csv"

    println("Input file:")
    println(inputPath)
    println()

    // ============================================================
    // READ CSV
    // ============================================================

    val df = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ssX")
      .option("mode", "PERMISSIVE")
      .csv(inputPath)

    // ============================================================
    // SCHEMA
    // ============================================================

    println("========== SCHEMA ==========")

    df.printSchema()

    println()

    // ============================================================
    // SAMPLE DATA
    // ============================================================

    println("========== SAMPLE DATA ==========")

    df.show(
      5,
      truncate = false
    )

    println()

    // ============================================================
    // RECORD COUNT
    // ============================================================

    println("========== RECORD COUNT ==========")

    val totalRecords = df.count()

    println(
      s"Total records: $totalRecords"
    )

    println()

    // ============================================================
    // RUN DATA QUALITY CHECKS
    // ============================================================

    println("====================================")
    println(" RUNNING DATA QUALITY CHECKS")
    println("====================================")

    val qualityResults =
      DataQualityChecker.runAllChecks(df)

    println()

    // ============================================================
    // DISPLAY RESULTS
    // ============================================================

    println("====================================")
    println(" DATA QUALITY RESULTS")
    println("====================================")

    qualityResults.foreach { result =>

      println(
        f"${result.status}%-5s | ${result.checkName}%-40s | ${result.details}"
      )
    }

    println()

    // ============================================================
    // CALCULATE SUMMARY
    // ============================================================

    val passedChecks =
      qualityResults.count(
        _.status == "PASS"
      )

    val warningChecks =
      qualityResults.count(
        _.status == "WARN"
      )

    val failedChecks =
      qualityResults.count(
        _.status == "FAIL"
      )

    val totalChecks =
      qualityResults.size

    // ============================================================
    // QUALITY SCORE
    // ============================================================

    val qualityScore: Double = {

      if (totalChecks == 0) {

        0.0

      } else {

        (
          passedChecks +
            warningChecks * 0.5
          ).toDouble /
          totalChecks.toDouble *
          100.0
      }
    }

    // ============================================================
    // QUALITY SUMMARY
    // ============================================================

    println("====================================")
    println(" QUALITY SUMMARY")
    println("====================================")

    println(
      s"Total Records  : $totalRecords"
    )

    println(
      s"Total Checks   : $totalChecks"
    )

    println(
      s"Passed Checks  : $passedChecks"
    )

    println(
      s"Warning Checks : $warningChecks"
    )

    println(
      s"Failed Checks  : $failedChecks"
    )

    println(
      f"Quality Score  : $qualityScore%.2f%%"
    )

    println()

    // ============================================================
    // CREATE OUTPUT DATAFRAME
    // ============================================================

    import spark.implicits._

    val qualityReportDf =
      qualityResults
        .toDF(
          "check_name",
          "status",
          "details",
          "metric"
        )

    // ============================================================
    // WRITE QUALITY REPORT
    // ============================================================

    println("====================================")
    println(" WRITING QUALITY REPORT")
    println("====================================")

    qualityReportDf
      .coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv("output/quality_report")

    println(
      "Quality report written to: output/quality_report"
    )

    println()

    // ============================================================
    // CREATE JSON SUMMARY
    // ============================================================

    val summaryDf =
      Seq(
        (
          totalRecords,
          totalChecks,
          passedChecks,
          warningChecks,
          failedChecks,
          qualityScore
        )
      )
        .toDF(
          "total_records",
          "total_checks",
          "passed_checks",
          "warning_checks",
          "failed_checks",
          "quality_score"
        )

    // ============================================================
    // WRITE JSON SUMMARY
    // ============================================================

    summaryDf
      .coalesce(1)
      .write
      .mode("overwrite")
      .json("output/quality_summary")

    println(
      "Quality summary written to: output/quality_summary"
    )

    println()

    // ============================================================
    // FINAL STATUS
    // ============================================================

    println("====================================")
    println(" DATA QUALITY CHECK COMPLETED")
    println("====================================")

    if (failedChecks == 0) {

      println(
        "FINAL STATUS: PASS"
      )

    } else {

      println(
        "FINAL STATUS: FAIL"
      )
    }

    println()

    // ============================================================
    // STOP SPARK
    // ============================================================

    spark.stop()
  }
}