import os

import sys

from pathlib import Path

import pytest
 
# Automatically locate the repo's src/ folder in Databricks Repos, VS Code, or GitHub CI

repo_src = str(Path(__file__).resolve().parents[1] / "src")

if repo_src not in sys.path:

    sys.path.insert(0, repo_src)
 
from solution import (

    audit_and_error_handler,

    calculate_stock_and_replenishment,

    clean_inventory_data,

    get_spark_session,

    integrate_datasets,

    prepare_gold_summary,

    validate_and_quarantine,

)

 
 
 
@pytest.fixture(scope="session")

def spark():

    session = get_spark_session("FreshCartUnitTests")

    yield session

    session.stop()
 
 
def test_normal_replenishment_calculation(spark):

    inv = spark.createDataFrame(

        [("2026-11-28", "WH01", "P1001", "100", "20", "EACH"), ("2026-11-28", "WH01", "P1002", "200", "0", "EACH")],

        ["snapshot_date", "warehouse_id", "product_id", "opening_stock", "received_stock", "uom"],

    )

    sales = spark.createDataFrame(

        [("2026-11-28", "WH01", "P1001", "90"), ("2026-11-28", "WH01", "P1002", "50")],

        ["sale_date", "warehouse_id", "product_id", "sold_quantity"],

    )

    prod = spark.createDataFrame(

        [("P1001", "Organic Milk", "Dairy", "50", "200", "1"), ("P1002", "Brown Bread", "Bakery", "80", "250", "1")],

        ["product_id", "product_name", "category", "reorder_level", "target_stock", "case_pack"],

    )

    wh = spark.createDataFrame([("WH01", "Central Hub")], ["warehouse_id", "warehouse_name"])
 
    clean = clean_inventory_data({"inventory": inv, "sales": sales, "product_master": prod, "warehouses": wh})

    valid_inv, valid_sales, rejects = validate_and_quarantine(clean, "2026-11-28")

    silver = integrate_datasets(valid_inv, valid_sales, clean["product_master"], clean["warehouses"], "2026-11-28")

    gold, final_rejects = calculate_stock_and_replenishment(silver, rejects, "2026-11-28")
 
    rows = {r["product_id"]: r for r in gold.collect()}

    assert final_rejects.count() == 0

    assert rows["P1001"]["available_stock"] == 30

    assert rows["P1001"]["reorder_quantity"] == 170

    assert rows["P1002"]["available_stock"] == 150

    assert rows["P1002"]["reorder_quantity"] == 0
 
 
def test_missing_product_quarantine(spark):

    inv = spark.createDataFrame(

        [("2026-11-28", "WH01", "P9999", "50", "10", "EACH")],

        ["snapshot_date", "warehouse_id", "product_id", "opening_stock", "received_stock", "uom"],

    )

    sales = spark.createDataFrame([], "sale_date string, warehouse_id string, product_id string, sold_quantity string")

    prod = spark.createDataFrame(

        [("P1001", "Milk", "Dairy", "40", "150", "1")],

        ["product_id", "product_name", "category", "reorder_level", "target_stock", "case_pack"],

    )

    wh = spark.createDataFrame([("WH01", "Central Hub")], ["warehouse_id", "warehouse_name"])
 
    clean = clean_inventory_data({"inventory": inv, "sales": sales, "product_master": prod, "warehouses": wh})

    valid_inv, _, rejects = validate_and_quarantine(clean, "2026-11-28")
 
    assert valid_inv.count() == 0

    assert rejects.count() == 1

    assert rejects.collect()[0]["reject_reason"] == "MISSING_PRODUCT_IN_MASTER"
 
 
def test_negative_available_stock_quarantined(spark):

    inv = spark.createDataFrame(

        [("2026-11-28", "WH01", "P1001", "10", "5", "EACH")],

        ["snapshot_date", "warehouse_id", "product_id", "opening_stock", "received_stock", "uom"],

    )

    sales = spark.createDataFrame(

        [("2026-11-28", "WH01", "P1001", "25")],

        ["sale_date", "warehouse_id", "product_id", "sold_quantity"],

    )

    prod = spark.createDataFrame(

        [("P1001", "Milk", "Dairy", "40", "150", "1")],

        ["product_id", "product_name", "category", "reorder_level", "target_stock", "case_pack"],

    )

    wh = spark.createDataFrame([("WH01", "Central Hub")], ["warehouse_id", "warehouse_name"])
 
    clean = clean_inventory_data({"inventory": inv, "sales": sales, "product_master": prod, "warehouses": wh})

    valid_inv, valid_sales, rejects = validate_and_quarantine(clean, "2026-11-28")

    silver = integrate_datasets(valid_inv, valid_sales, clean["product_master"], clean["warehouses"], "2026-11-28")

    gold, final_rejects = calculate_stock_and_replenishment(silver, rejects, "2026-11-28")
 
    assert gold.count() == 0

    assert final_rejects.count() == 1

    assert final_rejects.collect()[0]["reject_reason"] == "NEGATIVE_AVAILABLE_STOCK"
 
 
def test_empty_input_raises_error_and_logs_audit(spark):

    empty_gold = spark.createDataFrame(

        [],

        "product_id string, warehouse string, available_stock int, reorder_level int, reorder_quantity int, reorder_flag boolean, stock_status string, run_date string",

    )

    with pytest.raises(ValueError, match="Zero valid gold records"):

        prepare_gold_summary(empty_gold, "2026-11-28")
 
    audit = audit_and_error_handler("2026-11-28", "FAILED", 0, 0, 0, "Empty Gold output")

    assert audit["status"] == "FAILED"

 