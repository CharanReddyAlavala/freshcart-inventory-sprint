"""FreshCart inventory ETL: bronze -> silver -> gold replenishment pipeline."""

# =============================================================================
# Imports
# =============================================================================
import json
import logging
from datetime import datetime, timezone
from typing import Any, Dict, Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType


# =============================================================================
# Constants
# =============================================================================
PIPELINE_NAME = "pl_master_inventory_orchestrator"

INVENTORY_ALIASES = {
    "wh_id": "warehouse_id",
    "warehouse": "warehouse_id",
    "prod_id": "product_id",
    "sku": "product_id",
    "date": "snapshot_date",
    "stock_date": "snapshot_date",
    "open_stock": "opening_stock",
    "received_qty": "received_stock",
    "goods_received": "received_stock",
}

SALES_ALIASES = {
    "wh_id": "warehouse_id",
    "warehouse": "warehouse_id",
    "prod_id": "product_id",
    "sku": "product_id",
    "date": "sale_date",
    "transaction_date": "sale_date",
    "qty_sold": "sold_quantity",
    "quantity_sold": "sold_quantity",
    "quantity": "sold_quantity",
    "qty": "sold_quantity",
}

PRODUCT_ALIASES = {
    "prod_id": "product_id",
    "sku": "product_id",
    "title": "product_name",
    "name": "product_name",
    "reorder_point": "reorder_level",
    "target_level": "target_stock",
}

WAREHOUSE_ALIASES = {"wh_id": "warehouse_id", "warehouse": "warehouse_id", "name": "warehouse_name"}

SALES_TXN_ID_COLUMNS = ["sale_id", "transaction_id", "pos_id", "receipt_id"]


# =============================================================================
# Spark session
# =============================================================================
def get_spark_session(app_name: str = "FreshCartInventoryETL") -> SparkSession:
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


# =============================================================================
# Bronze layer: raw ingestion
# =============================================================================
def read_bronze_data(
    spark: SparkSession,
    inventory_path: str,
    sales_path: str,
    product_master_path: str,
    warehouses_path: str,
) -> Dict[str, DataFrame]:
    return {
        "inventory": spark.read.option("header", True).option("inferSchema", False).csv(inventory_path),
        "sales": spark.read.option("header", True).option("inferSchema", False).csv(sales_path),
        "product_master": spark.read.option("header", True).option("inferSchema", False).csv(product_master_path),
        "warehouses": spark.read.option("header", True).option("inferSchema", False).csv(warehouses_path),
    }


# =============================================================================
# Cleaning helpers
# =============================================================================
def _standardize_columns(df: DataFrame, alias_map: Dict[str, str]) -> DataFrame:
    for col_name in df.columns:
        clean_name = col_name.strip().lower().replace(" ", "_")
        df = df.withColumnRenamed(col_name, clean_name)
    for alias, canonical in alias_map.items():
        if alias in df.columns and canonical not in df.columns:
            df = df.withColumnRenamed(alias, canonical)
    return df


def _clean_product_id(col_expr):
    no_space_hyphen = F.regexp_replace(F.upper(F.trim(col_expr)), r"[\s\-]+", "")
    return F.regexp_replace(no_space_hyphen, r"^P0+(\d+)$", r"P$1")


def _clean_int_col(col_expr):
    no_commas = F.regexp_replace(F.trim(col_expr.cast("string")), ",", "")
    return F.coalesce(no_commas.cast(DoubleType()).cast(IntegerType()), F.lit(0))


# =============================================================================
# Silver layer: cleaning, validation, integration
# =============================================================================
def clean_inventory_data(raw_dfs: Dict[str, DataFrame]) -> Dict[str, DataFrame]:
    """Standardize column names, types and keys for all bronze datasets."""
    inv = _standardize_columns(raw_dfs["inventory"], INVENTORY_ALIASES)
    sales = _standardize_columns(raw_dfs["sales"], SALES_ALIASES)
    prod = _standardize_columns(raw_dfs["product_master"], PRODUCT_ALIASES)
    wh = _standardize_columns(raw_dfs["warehouses"], WAREHOUSE_ALIASES)

    # --- Inventory ---
    if "snapshot_date" not in inv.columns:
        inv = inv.withColumn("snapshot_date", F.lit("UNKNOWN"))
    if "uom" not in inv.columns:
        inv = inv.withColumn("uom", F.lit("EACH"))

    inv = (
        inv.withColumn("snapshot_date", F.trim(F.col("snapshot_date")))
        .withColumn("warehouse_id", F.upper(F.trim(F.col("warehouse_id"))))
        .withColumn("product_id", _clean_product_id(F.col("product_id")))
        .withColumn("opening_stock", F.abs(_clean_int_col(F.col("opening_stock"))))
        .withColumn("received_stock", F.abs(_clean_int_col(F.col("received_stock"))))
        .withColumn("uom", F.upper(F.trim(F.col("uom"))))
        .dropDuplicates(["snapshot_date", "warehouse_id", "product_id"])
    )

    # --- Sales ---
    if "sale_date" not in sales.columns:
        sales = sales.withColumn("sale_date", F.lit("UNKNOWN"))

    sales = (
        sales.withColumn("sale_date", F.trim(F.col("sale_date")))
        .withColumn("warehouse_id", F.upper(F.trim(F.col("warehouse_id"))))
        .withColumn("product_id", _clean_product_id(F.col("product_id")))
        .withColumn("sold_quantity", F.abs(_clean_int_col(F.col("sold_quantity"))))
    )
    for txn_col in SALES_TXN_ID_COLUMNS:
        if txn_col in sales.columns:
            sales = sales.dropDuplicates([txn_col])
            break

    # --- Product master ---
    prod = (
        prod.withColumn("product_id", _clean_product_id(F.col("product_id")))
        .withColumn("reorder_level", F.abs(_clean_int_col(F.col("reorder_level"))))
        .withColumn("target_stock", F.abs(_clean_int_col(F.col("target_stock"))))
        .filter(F.col("product_id").rlike(r"^P\d{4}$"))
        .dropDuplicates(["product_id"])
    )
    if "case_pack" in prod.columns:
        prod = prod.withColumn("case_pack", F.greatest(F.lit(1), _clean_int_col(F.col("case_pack"))))
    else:
        prod = prod.withColumn("case_pack", F.lit(1))
    if "product_name" not in prod.columns:
        prod = prod.withColumn("product_name", F.col("product_id"))
    if "category" not in prod.columns:
        prod = prod.withColumn("category", F.lit("General"))

    # --- Warehouses ---
    wh = (
        wh.withColumn("warehouse_id", F.upper(F.trim(F.col("warehouse_id"))))
        .filter(F.col("warehouse_id").rlike(r"^WH\d+$"))
        .dropDuplicates(["warehouse_id"])
    )
    if "warehouse_name" not in wh.columns:
        wh = wh.withColumn("warehouse_name", F.col("warehouse_id"))

    return {"inventory": inv, "sales": sales, "product_master": prod, "warehouses": wh}


def validate_and_quarantine(
    clean_dfs: Dict[str, DataFrame], run_date: str
) -> Tuple[DataFrame, DataFrame, DataFrame]:
    inv, sales = clean_dfs["inventory"], clean_dfs["sales"]
    prod = clean_dfs["product_master"].select("product_id")
    wh = clean_dfs["warehouses"].select("warehouse_id")

    inv_bad_prod = inv.join(prod, "product_id", "left_anti").withColumn("reject_reason", F.lit("MISSING_PRODUCT_IN_MASTER"))
    inv_s1 = inv.join(prod, "product_id", "inner")

    inv_bad_wh = inv_s1.join(wh, "warehouse_id", "left_anti").withColumn("reject_reason", F.lit("INVALID_WAREHOUSE_ID"))
    valid_inv = inv_s1.join(wh, "warehouse_id", "inner")

    sales_bad_prod = sales.join(prod, "product_id", "left_anti").withColumn("reject_reason", F.lit("SALES_MISSING_PRODUCT_IN_MASTER"))
    sales_s1 = sales.join(prod, "product_id", "inner")

    sales_bad_wh = sales_s1.join(wh, "warehouse_id", "left_anti").withColumn("reject_reason", F.lit("SALES_INVALID_WAREHOUSE_ID"))
    valid_sales = sales_s1.join(wh, "warehouse_id", "inner")

    def _format_reject(df: DataFrame, source_name: str, date_col: str) -> DataFrame:
        eff_date = F.when(F.col(date_col) != "UNKNOWN", F.col(date_col)).otherwise(F.lit(run_date))
        return df.select(
            eff_date.alias("run_date"),
            F.lit(source_name).alias("source_dataset"),
            F.col("product_id"),
            F.col("warehouse_id").alias("warehouse"),
            F.lit(None).cast(IntegerType()).alias("available_stock"),
            F.col("reject_reason"),
            F.to_json(F.struct(*[c for c in df.columns if c != "reject_reason"])).alias("raw_payload"),
        )

    rejects_df = (
        _format_reject(inv_bad_prod, "inventory", "snapshot_date")
        .unionByName(_format_reject(inv_bad_wh, "inventory", "snapshot_date"))
        .unionByName(_format_reject(sales_bad_prod, "sales", "sale_date"))
        .unionByName(_format_reject(sales_bad_wh, "sales", "sale_date"))
    )
    return valid_inv, valid_sales, rejects_df


def integrate_datasets(
    valid_inv: DataFrame,
    valid_sales: DataFrame,
    product_master: DataFrame,
    warehouses: DataFrame,
    run_date: str,
) -> DataFrame:
    inv_dated = valid_inv.withColumn(
        "run_date", F.when(F.col("snapshot_date") != "UNKNOWN", F.col("snapshot_date")).otherwise(F.lit(run_date))
    )
    sales_dated = valid_sales.withColumn(
        "run_date", F.when(F.col("sale_date") != "UNKNOWN", F.col("sale_date")).otherwise(F.lit(run_date))
    )

    agg_sales = sales_dated.groupBy("run_date", "warehouse_id", "product_id").agg(
        F.sum("sold_quantity").cast(IntegerType()).alias("sold_quantity")
    )

    return (
        inv_dated.join(agg_sales, on=["run_date", "warehouse_id", "product_id"], how="left")
        .withColumn("sold_quantity", F.coalesce(F.col("sold_quantity"), F.lit(0)))
        .join(
            product_master.select("product_id", "product_name", "category", "reorder_level", "target_stock", "case_pack"),
            on="product_id",
            how="inner",
        )
        .join(warehouses.select("warehouse_id", "warehouse_name"), on="warehouse_id", how="inner")
        .withColumn(
            "opening_stock",
            F.when(F.col("uom") == "CASE", F.col("opening_stock") * F.col("case_pack")).otherwise(F.col("opening_stock")),
        )
        .withColumn(
            "received_stock",
            F.when(F.col("uom") == "CASE", F.col("received_stock") * F.col("case_pack")).otherwise(F.col("received_stock")),
        )
        .withColumn("uom", F.lit("EACH"))
    )


# =============================================================================
# Gold layer: stock calculation & replenishment
# =============================================================================
def calculate_stock_and_replenishment(
    silver_df: DataFrame, existing_rejects_df: DataFrame, run_date: str
) -> Tuple[DataFrame, DataFrame]:
    calc_df = silver_df.withColumn(
        "available_stock",
        (F.col("opening_stock") + F.col("received_stock") - F.col("sold_quantity")).cast(IntegerType()),
    )

    neg_stock_rejects = calc_df.filter(F.col("available_stock") < 0).select(
        F.col("run_date"),
        F.lit("gold_calculation").alias("source_dataset"),
        F.col("product_id"),
        F.col("warehouse_id").alias("warehouse"),
        F.col("available_stock"),
        F.lit("NEGATIVE_AVAILABLE_STOCK").alias("reject_reason"),
        F.to_json(F.struct(*calc_df.columns)).alias("raw_payload"),
    )
    combined_rejects = existing_rejects_df.unionByName(neg_stock_rejects)

    valid_calc_df = calc_df.filter(F.col("available_stock") >= 0)

    gold_df = (
        valid_calc_df.withColumn("reorder_flag", F.col("available_stock") < F.col("reorder_level"))
        .withColumn(
            "reorder_quantity",
            F.when(
                F.col("reorder_flag"),
                F.greatest(F.lit(0), F.col("target_stock") - F.col("available_stock")),
            )
            .otherwise(F.lit(0))
            .cast(IntegerType()),
        )
        .withColumn(
            "stock_status",
            F.when(F.col("available_stock") == 0, F.lit("OUT_OF_STOCK"))
            .when(F.col("reorder_flag"), F.lit("REORDER_NEEDED"))
            .otherwise(F.lit("HEALTHY")),
        )
        .select(
            "product_id",
            F.col("warehouse_id").alias("warehouse"),
            "available_stock",
            "reorder_level",
            "reorder_quantity",
            "reorder_flag",
            "stock_status",
            "run_date",
        )
    )
    return gold_df, combined_rejects


def prepare_gold_summary(gold_df: DataFrame, run_date: str) -> Dict[str, Any]:
    """Build run-level KPIs from the gold dataset; fail if no valid rows were produced."""
    total_rows = gold_df.count()
    if total_rows == 0:
        raise ValueError(f"Zero valid gold records produced for run_date={run_date}.")

    return {
        "run_date": run_date,
        "valid_records": total_rows,
        "reorder_items_count": gold_df.filter(F.col("reorder_flag")).count(),
        "out_of_stock_count": gold_df.filter(F.col("stock_status") == "OUT_OF_STOCK").count(),
        "total_reorder_units": int(gold_df.agg(F.coalesce(F.sum("reorder_quantity"), F.lit(0))).collect()[0][0]),
    }


# =============================================================================
# Audit & error handling
# =============================================================================
def audit_and_error_handler(
    run_date: str,
    status: str,
    records_processed: int,
    records_valid: int,
    records_rejected: int,
    error_message: str = "",
) -> Dict[str, Any]:
    """Emit a structured audit log entry for the pipeline run and return it."""
    payload = {
        "pipeline_name": PIPELINE_NAME,
        "run_date": run_date,
        "status": status.upper(),
        "records_processed": int(records_processed),
        "records_valid": int(records_valid),
        "records_rejected": int(records_rejected),
        "error_message": error_message,
        "logged_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    logging.info("PIPELINE_AUDIT: %s", json.dumps(payload))
    return payload
