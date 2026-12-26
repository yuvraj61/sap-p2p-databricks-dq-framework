# OOP Data Quality Framework (ContractLoader + P2PDataQualityEngine)
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import json


class ContractLoader:
    """Loads declarative JSON data contracts."""
    @staticmethod
    def load(dbutils_ref, path: str) -> dict:
        raw_content = dbutils_ref.fs.head(path, 65536)
        return json.loads(raw_content)


class P2PDataQualityEngine:
    """
    Reusable OOP Data Quality & Medallion Transformation Engine for SAP HANA P2P data.
    """
    def __init__(self, spark: SparkSession, contract: dict):
        self.spark = spark
        self.contract = contract
        self.tables = contract["tables"]
        self.high_value_threshold = contract["dq_rules"]["high_value_threshold"]

    def standardize_and_dedup_invoices(self, bronze_inv: DataFrame) -> DataFrame:
        standardized = (
            bronze_inv
            .withColumn("posting_date", F.to_date(F.trim(F.col("BUDAT_RAW")), "yyyy-MM-dd"))
            .withColumnRenamed("UPDATED_TS", "updated_ts")
            .withColumn("invoice_amount", F.coalesce(F.col("RMWWR"), F.lit(0.0)))
            .withColumn(
                "approval_tier",
                F.when(F.col("invoice_amount") >= self.high_value_threshold, "VP_APPROVAL")
                 .when(F.col("invoice_amount") > 0, "STANDARD_APPROVAL")
                 .otherwise("HOLD_REVIEW")
            )
            # Replaced Python UDF with native Catalyst when()/otherwise()
            .withColumn(
                "risk_band",
                F.when(F.col("RMWWR").isNull() | (F.col("RMWWR") <= 0), "CRITICAL")
                 .when(F.col("RMWWR") >= 10000, "HIGH_RISK")
                 .otherwise("LOW_RISK")
            )
            .withColumnRenamed("BELNR", "invoice_id")
            .withColumnRenamed("LIFNR", "vendor_id")
            .withColumnRenamed("STATUS", "payment_status")
            .withColumnRenamed("EBELN_LIST", "po_list")
            .drop("BUDAT_RAW", "RMWWR")
            .withColumn("updated_ts", F.to_timestamp("updated_ts"))
        )

        dedup_win = Window.partitionBy("invoice_id").orderBy(F.col("updated_ts").desc_nulls_last())
        return (
            standardized
            .withColumn("rn", F.row_number().over(dedup_win))
            .filter(F.col("rn") == 1)
            .drop("rn")
            .withColumn("_processed_at", F.current_timestamp())
        )

    def apply_dq_and_split(self, silver_inv: DataFrame, vendor_df: DataFrame):
        vendors_clean = vendor_df.select(
            F.col("LIFNR").alias("vendor_id"),
            F.col("NAME1").alias("vendor_name"),
            F.col("LAND1").alias("country"),
            F.col("STATUS").alias("vendor_status"),
            F.lit(True).alias("_vendor_exists")
        )

        # Single Left Join handles BOTH enrichment and orphan detection (no .collect())
        enriched = silver_inv.join(vendors_clean, on="vendor_id", how="left")

        flagged = enriched.withColumn(
            "dq_failure_reason",
            F.when(F.col("invoice_amount") <= 0, "MISSING_OR_INVALID_AMOUNT")
             .when(F.col("_vendor_exists").isNull(), "ORPHAN_VENDOR_ID")
             .when(F.col("vendor_status") == "BLOCKED", "BLOCKED_VENDOR")
             .otherwise("PASSED")
        ).drop("_vendor_exists").cache()

        valid_df = flagged.filter(F.col("dq_failure_reason") == "PASSED").drop("dq_failure_reason")
        quarantine_df = flagged.filter(F.col("dq_failure_reason") != "PASSED")

        flagged.createOrReplaceTempView("vw_p2p_dq_audit")
        return flagged, valid_df, quarantine_df

    def build_gold_outputs(self, valid_df: DataFrame, quarantine_df: DataFrame):
        # 1. Aggregate spend AT INVOICE GRAIN before exploding POs (fixes fan-out bug)
        vendor_spend = (
            valid_df
            .groupBy("vendor_id", "vendor_name", "country")
            .agg(
                F.countDistinct("invoice_id").alias("valid_invoices"),
                F.sum("invoice_amount").alias("total_approved_spend")
            )
        )

        # 2. Explode PO arrays separately for lineage tracking
        vendor_po_lineage = (
            valid_df
            .select("vendor_id", F.explode_outer("po_list").alias("po_number"))
            .groupBy("vendor_id")
            .agg(
                F.collect_list("po_number").alias("audit_po_trail_with_dupes"),
                F.collect_set("po_number").alias("distinct_pos_linked")
            )
        )

        gold_scorecard = (
            vendor_spend
            .join(vendor_po_lineage, on="vendor_id", how="left")
            .orderBy(F.col("total_approved_spend").desc())
        )

        # 3. Governance KPI Summary Table
        valid_cnt = valid_df.count()
        quarantine_cnt = quarantine_df.count()
        total_cnt = valid_cnt + quarantine_cnt
        pass_rate = round((valid_cnt / total_cnt) * 100, 2) if total_cnt > 0 else 0.0

        gold_metrics = self.spark.createDataFrame(
            [(total_cnt, valid_cnt, quarantine_cnt, pass_rate)],
            ["total_invoices_processed", "passed_count", "quarantined_count", "dq_pass_rate_pct"]
        ).withColumn("run_ts", F.current_timestamp())

        return gold_scorecard, gold_metrics

    def run(self):
        bronze_inv = self.spark.table(self.tables["bronze_invoices"])
        bronze_vendors = self.spark.table(self.tables["bronze_vendors"])

        silver_inv = self.standardize_and_dedup_invoices(bronze_inv)
        flagged, valid_df, quarantine_df = self.apply_dq_and_split(silver_inv, bronze_vendors)
        gold_scorecard, gold_metrics = self.build_gold_outputs(valid_df, quarantine_df)

        # Persist as Managed Delta Tables
        valid_df.write.format("delta").mode("overwrite").saveAsTable(self.tables["silver_valid"])
        quarantine_df.write.format("delta").mode("overwrite").saveAsTable(self.tables["silver_quarantine"])
        gold_scorecard.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(self.tables["gold_scorecard"])
        # Append metrics so Power BI / governance dashboards keep daily history
        gold_metrics.write.format("delta").mode("append").saveAsTable(self.tables["gold_metrics"])

        # Release cache after actions complete
        flagged.unpersist()

        return valid_df, quarantine_df, gold_scorecard, gold_metrics