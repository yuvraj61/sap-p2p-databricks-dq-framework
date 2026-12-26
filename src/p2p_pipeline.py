from pyspark.sql import SparkSession
from src.dq_framework import ContractLoader, P2PDataQualityEngine


def run_p2p_pipeline(spark: SparkSession, dbutils_ref, contract_path: str):
    """
    Entry point for the SAP HANA P2P Data Quality & Medallion Pipeline.
    Loads the declarative JSON contract and executes the DQ engine.
    """
    print(f"Loading contract from: {contract_path}")
    contract = ContractLoader.load(dbutils_ref, contract_path)

    print(f"Initializing P2PDataQualityEngine for: {contract.get('pipeline_name')}")
    engine = P2PDataQualityEngine(spark, contract)

    valid_df, quarantine_df, gold_scorecard, gold_metrics = engine.run()

    print("Pipeline completed successfully.")
    return valid_df, quarantine_df, gold_scorecard, gold_metrics


if __name__ == "__main__":
    # Default execution path when invoked directly in Databricks
    CONTRACT_PATH = "/Volumes/databrickyuvi/bronze/bronze_volume/p2p_dq_contract.json"
    spark = SparkSession.builder.getOrCreate()
    # Note: In Databricks, `dbutils` is injected automatically into the notebook scope.
    run_p2p_pipeline(spark, dbutils, CONTRACT_PATH)