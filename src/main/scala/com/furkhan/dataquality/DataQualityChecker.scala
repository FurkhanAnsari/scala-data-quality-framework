package com.furkhan.dataquality

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object DataQualityChecker {

  // ============================================================
  // RESULT MODEL
  // ============================================================

  case class QualityCheckResult(
                                 checkName: String,
                                 status: String,
                                 details: String,
                                 metric: String
                               )

  // ============================================================
  // HELPER METHODS
  // ============================================================

  /**
   * Safely convert Spark Row values to Long.
   *
   * This is important because Spark may return:
   * Integer, Long, Double, Decimal, etc.
   *
   * We should NOT use row.getLong() blindly.
   */
  private def toLong(value: Any): Long = {

    if (value == null) {
      0L
    } else {
      value match {

        case n: java.lang.Number =>
          n.longValue()

        case s: String =>
          try {
            s.toLong
          } catch {
            case _: NumberFormatException => 0L
          }

        case _ =>
          0L
      }
    }
  }

  /**
   * Safely convert Spark Row values to Double.
   */
  private def toDouble(value: Any): Double = {

    if (value == null) {
      0.0
    } else {
      value match {

        case n: java.lang.Number =>
          n.doubleValue()

        case s: String =>
          try {
            s.toDouble
          } catch {
            case _: NumberFormatException => 0.0
          }

        case _ =>
          0.0
      }
    }
  }

  // ============================================================
  // NULL COUNT CHECK
  // ============================================================

  /**
   * Counts NULL values for every column.
   *
   * IMPORTANT:
   * This implementation does NOT use row.getLong().
   * Therefore it works correctly with Integer, Long, Double, etc.
   */
  def countNulls(df: DataFrame): Map[String, Long] = {

    if (df.columns.isEmpty) {
      return Map.empty[String, Long]
    }

    val expressions = df.columns.map { columnName =>
      sum(
        when(col(columnName).isNull, 1)
          .otherwise(0)
      ).alias(columnName)
    }

    val row = df.agg(expressions.head, expressions.tail: _*).first()

    df.columns.zipWithIndex.map {
      case (columnName, index) =>
        columnName -> toLong(row.get(index))
    }.toMap
  }

  // ============================================================
  // DUPLICATE ROW CHECK
  // ============================================================

  def countDuplicateRows(df: DataFrame): Long = {

    val totalRecords = df.count()

    val distinctRecords = df
      .dropDuplicates()
      .count()

    totalRecords - distinctRecords
  }

  // ============================================================
  // DUPLICATE ID CHECK
  // ============================================================

  def countDuplicateIds(
                         df: DataFrame,
                         idColumn: String
                       ): Long = {

    if (!df.columns.contains(idColumn)) {
      return 0L
    }

    val totalIds = df
      .filter(col(idColumn).isNotNull)
      .count()

    val distinctIds = df
      .filter(col(idColumn).isNotNull)
      .select(idColumn)
      .distinct()
      .count()

    totalIds - distinctIds
  }

  // ============================================================
  // REQUIRED COLUMN CHECK
  // ============================================================

  def checkRequiredColumns(
                            df: DataFrame,
                            requiredColumns: Seq[String]
                          ): QualityCheckResult = {

    val actualColumns = df.columns.toSet

    val missingColumns =
      requiredColumns.filterNot(actualColumns.contains)

    if (missingColumns.isEmpty) {

      QualityCheckResult(
        checkName = "Required Columns",
        status = "PASS",
        details = "All required columns are present",
        metric = requiredColumns.size.toString
      )

    } else {

      QualityCheckResult(
        checkName = "Required Columns",
        status = "FAIL",
        details =
          s"Missing columns: ${missingColumns.mkString(", ")}",
        metric = missingColumns.size.toString
      )
    }
  }

  // ============================================================
  // SCHEMA CHECK
  // ============================================================

  def checkSchema(
                   df: DataFrame,
                   expectedSchema: Map[String, DataType]
                 ): QualityCheckResult = {

    val mismatches = expectedSchema.flatMap {
      case (columnName, expectedType) =>

        if (!df.columns.contains(columnName)) {

          Some(
            s"$columnName: column missing"
          )

        } else {

          val actualType =
            df.schema(columnName).dataType

          if (actualType != expectedType) {

            Some(
              s"$columnName expected $expectedType but found $actualType"
            )

          } else {
            None
          }
        }
    }

    if (mismatches.isEmpty) {

      QualityCheckResult(
        checkName = "Schema Validation",
        status = "PASS",
        details = "All expected column types are correct",
        metric = expectedSchema.size.toString
      )

    } else {

      QualityCheckResult(
        checkName = "Schema Validation",
        status = "FAIL",
        details = mismatches.mkString("; "),
        metric = mismatches.size.toString
      )
    }
  }

  // ============================================================
  // NULL QUALITY CHECK
  // ============================================================

  def nullQualityChecks(
                         df: DataFrame,
                         warningThreshold: Double = 0.05,
                         failureThreshold: Double = 0.20
                       ): Seq[QualityCheckResult] = {

    val totalRecords = df.count()

    if (totalRecords == 0) {
      return Seq.empty
    }

    val nullCounts = countNulls(df)

    df.columns.map { columnName =>

      val nullCount =
        nullCounts.getOrElse(columnName, 0L)

      val percentage =
        nullCount.toDouble / totalRecords.toDouble

      val status =
        if (nullCount == 0) {
          "PASS"
        } else if (percentage <= warningThreshold) {
          "WARN"
        } else if (percentage <= failureThreshold) {
          "WARN"
        } else {
          "FAIL"
        }

      QualityCheckResult(
        checkName = s"Null Check - $columnName",
        status = status,
        details =
          f"$nullCount%,d null values (${percentage * 100}%.2f%%)",
        metric = nullCount.toString
      )
    }
  }

  // ============================================================
  // DUPLICATE ROW QUALITY CHECK
  // ============================================================

  def duplicateRowCheck(
                         df: DataFrame
                       ): QualityCheckResult = {

    val duplicateCount =
      countDuplicateRows(df)

    if (duplicateCount == 0) {

      QualityCheckResult(
        checkName = "Duplicate Rows",
        status = "PASS",
        details = "No duplicate rows found",
        metric = "0"
      )

    } else {

      QualityCheckResult(
        checkName = "Duplicate Rows",
        status = "FAIL",
        details =
          s"$duplicateCount duplicate rows found",
        metric = duplicateCount.toString
      )
    }
  }

  // ============================================================
  // DUPLICATE ID QUALITY CHECK
  // ============================================================

  def duplicateIdCheck(
                        df: DataFrame,
                        idColumn: String
                      ): QualityCheckResult = {

    if (!df.columns.contains(idColumn)) {

      QualityCheckResult(
        checkName = "Duplicate ID",
        status = "FAIL",
        details =
          s"ID column '$idColumn' does not exist",
        metric = "0"
      )

    } else {

      val duplicateIds =
        countDuplicateIds(df, idColumn)

      if (duplicateIds == 0) {

        QualityCheckResult(
          checkName = "Duplicate ID",
          status = "PASS",
          details =
            s"No duplicate values found in $idColumn",
          metric = "0"
        )

      } else {

        QualityCheckResult(
          checkName = "Duplicate ID",
          status = "FAIL",
          details =
            s"$duplicateIds duplicate $idColumn values found",
          metric = duplicateIds.toString
        )
      }
    }
  }

  // ============================================================
  // NEGATIVE VALUE CHECK
  // ============================================================

  def checkNonNegative(
                        df: DataFrame,
                        columnName: String
                      ): QualityCheckResult = {

    if (!df.columns.contains(columnName)) {

      return QualityCheckResult(
        checkName = s"Non-Negative Check - $columnName",
        status = "FAIL",
        details = s"Column $columnName does not exist",
        metric = "0"
      )
    }

    val negativeCount =
      df.filter(
        col(columnName).isNotNull &&
          col(columnName) < 0
      ).count()

    if (negativeCount == 0) {

      QualityCheckResult(
        checkName = s"Non-Negative Check - $columnName",
        status = "PASS",
        details =
          s"No negative values found in $columnName",
        metric = "0"
      )

    } else {

      QualityCheckResult(
        checkName = s"Non-Negative Check - $columnName",
        status = "FAIL",
        details =
          s"$negativeCount negative values found",
        metric = negativeCount.toString
      )
    }
  }

  // ============================================================
  // CLAIM COST VALIDATION
  // ============================================================

  def checkClaimCost(
                      df: DataFrame
                    ): QualityCheckResult = {

    val columnName = "TOTAL_CLAIM_COST"

    if (!df.columns.contains(columnName)) {

      return QualityCheckResult(
        checkName = "Claim Cost Validation",
        status = "FAIL",
        details =
          s"$columnName column is missing",
        metric = "0"
      )
    }

    val invalidCount =
      df.filter(
        col(columnName).isNull ||
          col(columnName) < 0
      ).count()

    if (invalidCount == 0) {

      QualityCheckResult(
        checkName = "Claim Cost Validation",
        status = "PASS",
        details =
          "All claim costs are present and non-negative",
        metric = "0"
      )

    } else {

      QualityCheckResult(
        checkName = "Claim Cost Validation",
        status = "FAIL",
        details =
          s"$invalidCount invalid claim cost records found",
        metric = invalidCount.toString
      )
    }
  }

  // ============================================================
  // PAYER COVERAGE VALIDATION
  // ============================================================

  def checkPayerCoverage(
                          df: DataFrame
                        ): QualityCheckResult = {

    val coverageColumn = "PAYER_COVERAGE"
    val costColumn = "TOTAL_CLAIM_COST"

    if (
      !df.columns.contains(coverageColumn) ||
        !df.columns.contains(costColumn)
    ) {

      return QualityCheckResult(
        checkName = "Payer Coverage Validation",
        status = "FAIL",
        details =
          "Required cost columns are missing",
        metric = "0"
      )
    }

    val invalidCount =
      df.filter(
        col(coverageColumn).isNotNull &&
          col(costColumn).isNotNull &&
          (
            col(coverageColumn) < 0 ||
              col(coverageColumn) > col(costColumn)
            )
      ).count()

    if (invalidCount == 0) {

      QualityCheckResult(
        checkName = "Payer Coverage Validation",
        status = "PASS",
        details =
          "Payer coverage values are valid",
        metric = "0"
      )

    } else {

      QualityCheckResult(
        checkName = "Payer Coverage Validation",
        status = "FAIL",
        details =
          s"$invalidCount records have invalid payer coverage",
        metric = invalidCount.toString
      )
    }
  }

  // ============================================================
  // DATE VALIDATION
  // ============================================================

  def checkDateOrder(
                      df: DataFrame
                    ): QualityCheckResult = {

    if (
      !df.columns.contains("START") ||
        !df.columns.contains("STOP")
    ) {

      return QualityCheckResult(
        checkName = "Date Validation",
        status = "FAIL",
        details =
          "START or STOP column is missing",
        metric = "0"
      )
    }

    val invalidDates =
      df.filter(
        col("START").isNull ||
          col("STOP").isNull ||
          col("STOP") < col("START")
      ).count()

    if (invalidDates == 0) {

      QualityCheckResult(
        checkName = "Date Validation",
        status = "PASS",
        details =
          "All START and STOP dates are valid",
        metric = "0"
      )

    } else {

      QualityCheckResult(
        checkName = "Date Validation",
        status = "FAIL",
        details =
          s"$invalidDates records have invalid date ranges",
        metric = invalidDates.toString
      )
    }
  }

  // ============================================================
  // EMPTY ID CHECK
  // ============================================================

  def checkEmptyIds(
                     df: DataFrame
                   ): QualityCheckResult = {

    if (!df.columns.contains("Id")) {

      return QualityCheckResult(
        checkName = "ID Completeness",
        status = "FAIL",
        details = "Id column is missing",
        metric = "0"
      )
    }

    val invalidIds =
      df.filter(
        col("Id").isNull ||
          trim(col("Id")) === ""
      ).count()

    if (invalidIds == 0) {

      QualityCheckResult(
        checkName = "ID Completeness",
        status = "PASS",
        details =
          "All records contain a valid Id",
        metric = "0"
      )

    } else {

      QualityCheckResult(
        checkName = "ID Completeness",
        status = "FAIL",
        details =
          s"$invalidIds records have missing/empty Id",
        metric = invalidIds.toString
      )
    }
  }

  // ============================================================
  // RUN ALL QUALITY CHECKS
  // ============================================================

  def runAllChecks(
                    df: DataFrame
                  ): Seq[QualityCheckResult] = {

    val requiredColumns = Seq(
      "Id",
      "START",
      "STOP",
      "PATIENT",
      "ORGANIZATION",
      "PROVIDER",
      "PAYER",
      "ENCOUNTERCLASS",
      "CODE",
      "DESCRIPTION",
      "BASE_ENCOUNTER_COST",
      "TOTAL_CLAIM_COST",
      "PAYER_COVERAGE",
      "REASONCODE",
      "REASONDESCRIPTION"
    )

    val expectedSchema = Map(
      "Id" -> StringType,
      "START" -> TimestampType,
      "STOP" -> TimestampType,
      "PATIENT" -> StringType,
      "ORGANIZATION" -> StringType,
      "PROVIDER" -> StringType,
      "PAYER" -> StringType,
      "ENCOUNTERCLASS" -> StringType,
      "CODE" -> IntegerType,
      "DESCRIPTION" -> StringType,
      "BASE_ENCOUNTER_COST" -> DoubleType,
      "TOTAL_CLAIM_COST" -> DoubleType,
      "PAYER_COVERAGE" -> DoubleType,
      "REASONCODE" -> LongType,
      "REASONDESCRIPTION" -> StringType
    )

    val results =
      Seq(
        checkRequiredColumns(
          df,
          requiredColumns
        ),

        checkSchema(
          df,
          expectedSchema
        ),

        duplicateRowCheck(df),

        duplicateIdCheck(
          df,
          "Id"
        ),

        checkEmptyIds(df),

        checkClaimCost(df),

        checkPayerCoverage(df),

        checkDateOrder(df)
      )

    val nullResults =
      nullQualityChecks(df)

    results ++ nullResults
  }
}