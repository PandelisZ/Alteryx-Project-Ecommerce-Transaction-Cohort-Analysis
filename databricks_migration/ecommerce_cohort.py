from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Mapping, Optional


@dataclass(frozen=True)
class ColumnDef:
    name: str
    spark_sql_type: str


_RAW_TRANSACTIONS_SCHEMA: List[ColumnDef] = [
    ColumnDef("tr_id", "STRING"),
    ColumnDef("p_id", "STRING"),
    ColumnDef("c_id", "STRING"),
    ColumnDef("tr_date", "STRING"),
    ColumnDef("online_order", "STRING"),
    ColumnDef("order_status", "STRING"),
    ColumnDef("brand", "STRING"),
    ColumnDef("product_line", "STRING"),
    ColumnDef("product_class", "STRING"),
    ColumnDef("product_size", "STRING"),
    ColumnDef("list_price", "STRING"),
    ColumnDef("standard_cost", "STRING"),
    ColumnDef("product_first_sold_date", "STRING"),
]

# Mirrors the Alteryx Select tool in Phase 1 (ToolID=3):
# - renames fields
# - drops product_class/product_size
# - casts list_price/standard_cost to Double
_CLEANED_TRANSACTIONS_SCHEMA: List[ColumnDef] = [
    ColumnDef("transaction_id", "STRING"),
    ColumnDef("product_id", "STRING"),
    ColumnDef("customer_id", "STRING"),
    ColumnDef("transaction_date", "STRING"),
    ColumnDef("online_order", "STRING"),
    ColumnDef("order_status", "STRING"),
    ColumnDef("brand", "STRING"),
    ColumnDef("product_line", "STRING"),
    ColumnDef("list_price", "DOUBLE"),
    ColumnDef("standard_cost", "DOUBLE"),
    ColumnDef("product_first_sold_date", "STRING"),
]


def raw_transactions_schema() -> List[ColumnDef]:
    return list(_RAW_TRANSACTIONS_SCHEMA)


def cleaned_transactions_schema() -> List[ColumnDef]:
    return list(_CLEANED_TRANSACTIONS_SCHEMA)


def _select_list_for_cleaned_view(source_view: str) -> str:
    return "\n".join(
        [
            f"  CAST(tr_id AS STRING) AS transaction_id,",
            f"  CAST(p_id AS STRING) AS product_id,",
            f"  CAST(c_id AS STRING) AS customer_id,",
            f"  CAST(tr_date AS STRING) AS transaction_date,",
            f"  CAST(online_order AS STRING) AS online_order,",
            f"  CAST(order_status AS STRING) AS order_status,",
            f"  CAST(brand AS STRING) AS brand,",
            f"  CAST(product_line AS STRING) AS product_line,",
            f"  CAST(list_price AS DOUBLE) AS list_price,",
            f"  CAST(standard_cost AS DOUBLE) AS standard_cost,",
            f"  CAST(product_first_sold_date AS STRING) AS product_first_sold_date",
        ]
    )


def sql_clean_transactions_view(
    *,
    source_view: str = "raw_transactions",
    cleaned_view: str = "cleaned_transactions",
) -> str:
    """SQL to create a cleaned view (Phase 1 - Data cleanup).

    The original Alteryx workflow wrote this to an Excel file; for Databricks migration
    we typically keep it as a view or materialize it to a Delta table.
    """

    select_list = _select_list_for_cleaned_view(source_view)
    return (
        f"CREATE OR REPLACE TEMP VIEW {cleaned_view} AS\n"
        f"SELECT\n{select_list}\n"
        f"FROM {source_view}"
    )


def sql_cohort_counts_pivot_view(
    *,
    cleaned_view: str = "cleaned_transactions",
    cohort_counts_view: str = "cohort_counts_pivot",
    max_months: int = 12,
    month_index_mode: str = "alteryx",
) -> str:
    """SQL to create the cohort pivot table (Phase 2).

    Alteryx logic (summarized):
      1) Filter order_status = 'Approved'
      2) Parse transaction_date (format: dd-MM-yyyy)
      3) Month-index each transaction relative to the dataset's first month
      4) cohort_month per customer = first observed month index
      5) cohort_index = transaction_month_index - cohort_month
      6) Pivot into columns 0..(max_months-1)

    Parameters
    ----------
    month_index_mode:
      - "alteryx" (default): matches the workflow's numeric subtraction of YYYYMM
        (YM - start_month).
      - "calendar": uses a true month index (year*12+month). Prefer this if your
        dataset crosses year boundaries.
    """

    if month_index_mode not in {"alteryx", "calendar"}:
        raise ValueError("month_index_mode must be 'alteryx' or 'calendar'")

    month_cols = []
    for i in range(max_months):
        month_cols.append(
            "  SUM(CASE WHEN cohort_index = {i} THEN customer_count ELSE 0 END) AS `{i}`".format(
                i=i
            )
        )

    month_cols_sql = ",\n".join(month_cols)

    if month_index_mode == "alteryx":
        month_indexing_ctes = (
            "ym_indexed AS (\n"
            "  SELECT\n"
            "    customer_id,\n"
            "    CAST(DATE_FORMAT(transaction_dt, 'yyyyMM') AS INT) AS ym\n"
            "  FROM approved\n"
            "),\n"
            "with_start AS (\n"
            "  SELECT\n"
            "    customer_id,\n"
            "    ym,\n"
            "    MIN(ym) OVER () AS start_month\n"
            "  FROM ym_indexed\n"
            "),\n"
            "tx_indexed AS (\n"
            "  SELECT\n"
            "    customer_id,\n"
            "    (ym - start_month) AS transaction_month_index\n"
            "  FROM with_start\n"
            ")\n"
        )
    else:
        month_indexing_ctes = (
            "month_indexed AS (\n"
            "  SELECT\n"
            "    customer_id,\n"
            "    (YEAR(transaction_dt) * 12 + MONTH(transaction_dt)) AS month_number\n"
            "  FROM approved\n"
            "),\n"
            "with_start AS (\n"
            "  SELECT\n"
            "    customer_id,\n"
            "    month_number,\n"
            "    MIN(month_number) OVER () AS start_month_number\n"
            "  FROM month_indexed\n"
            "),\n"
            "tx_indexed AS (\n"
            "  SELECT\n"
            "    customer_id,\n"
            "    (month_number - start_month_number) AS transaction_month_index\n"
            "  FROM with_start\n"
            ")\n"
        )

    return (
        f"CREATE OR REPLACE TEMP VIEW {cohort_counts_view} AS\n"
        "WITH approved AS (\n"
        f"  SELECT\n"
        "    customer_id,\n"
        "    TO_DATE(TRIM(transaction_date), 'dd-MM-yyyy') AS transaction_dt\n"
        f"  FROM {cleaned_view}\n"
        "  WHERE order_status = 'Approved'\n"
        "),\n"
        f"{month_indexing_ctes},\n"
        "with_cohort AS (\n"
        "  SELECT\n"
        "    customer_id,\n"
        "    transaction_month_index,\n"
        "    MIN(transaction_month_index) OVER (PARTITION BY customer_id) AS cohort_month\n"
        "  FROM tx_indexed\n"
        "),\n"
        "cohort_indexed AS (\n"
        "  SELECT\n"
        "    customer_id,\n"
        "    cohort_month,\n"
        "    (transaction_month_index - cohort_month) AS cohort_index\n"
        "  FROM with_cohort\n"
        "),\n"
        "counts AS (\n"
        "  SELECT\n"
        "    cohort_month,\n"
        "    cohort_index,\n"
        "    COUNT(DISTINCT customer_id) AS customer_count\n"
        "  FROM cohort_indexed\n"
        "  GROUP BY cohort_month, cohort_index\n"
        ")\n"
        "SELECT\n"
        "  cohort_month,\n"
        f"{month_cols_sql}\n"
        "FROM counts\n"
        "GROUP BY cohort_month\n"
        "ORDER BY cohort_month"
    )


def sql_cohort_retention_view(
    *,
    cohort_counts_view: str = "cohort_counts_pivot",
    cohort_retention_view: str = "cohort_retention",
    max_months: int = 12,
) -> str:
    """SQL to create retention percentages from the cohort counts pivot.

    Mirrors the Alteryx Multi-Field Formula:
      ([_CurrentField_] / [0]) * 100
    applied to columns 0..(max_months-1).
    """

    pct_cols = []
    for i in range(max_months):
        if i == 0:
            pct_cols.append("  CAST(`0` AS DOUBLE) AS `0`")
            continue

        pct_cols.append(
            "  CASE WHEN `0` = 0 THEN NULL ELSE ROUND((CAST(`{i}` AS DOUBLE) / CAST(`0` AS DOUBLE)) * 100, 2) END AS `{i}`".format(
                i=i
            )
        )

    pct_cols_sql = ",\n".join(pct_cols)

    return (
        f"CREATE OR REPLACE TEMP VIEW {cohort_retention_view} AS\n"
        "SELECT\n"
        "  cohort_month,\n"
        f"{pct_cols_sql}\n"
        f"FROM {cohort_counts_view}\n"
        "ORDER BY cohort_month"
    )


def sql_insights_views(
    *,
    cleaned_view: str = "cleaned_transactions",
    prefix: str = "insight_",
) -> Dict[str, str]:
    """Return SQL statements to create views for the Phase 3 business questions."""

    views: Dict[str, str] = {}

    views[prefix + "unique_brands"] = (
        f"CREATE OR REPLACE TEMP VIEW {prefix}unique_brands AS\n"
        f"SELECT DISTINCT brand AS Unique_brand_names\n"
        f"FROM {cleaned_view}\n"
        "WHERE brand IS NOT NULL\n"
        "ORDER BY Unique_brand_names"
    )

    views[prefix + "unique_customers"] = (
        f"CREATE OR REPLACE TEMP VIEW {prefix}unique_customers AS\n"
        f"SELECT COUNT(DISTINCT customer_id) AS unique_customers\n"
        f"FROM {cleaned_view}"
    )

    views[prefix + "approved_vs_unapproved"] = (
        f"CREATE OR REPLACE TEMP VIEW {prefix}approved_vs_unapproved AS\n"
        f"SELECT\n"
        "  order_status,\n"
        "  COUNT(transaction_id) AS transaction_count\n"
        f"FROM {cleaned_view}\n"
        "GROUP BY order_status\n"
        "ORDER BY transaction_count DESC"
    )

    views[prefix + "avg_list_price_by_product_line"] = (
        f"CREATE OR REPLACE TEMP VIEW {prefix}avg_list_price_by_product_line AS\n"
        f"SELECT\n"
        "  product_line,\n"
        "  ROUND(AVG(list_price), 2) AS Avg_list_price\n"
        f"FROM {cleaned_view}\n"
        "GROUP BY product_line\n"
        "ORDER BY Avg_list_price DESC"
    )

    views[prefix + "products_list_price_gt_2x_cost"] = (
        f"CREATE OR REPLACE TEMP VIEW {prefix}products_list_price_gt_2x_cost AS\n"
        "WITH filtered AS (\n"
        f"  SELECT product_id, brand, list_price, standard_cost\n"
        f"  FROM {cleaned_view}\n"
        "  WHERE list_price > 2 * standard_cost\n"
        ")\n"
        "SELECT\n"
        "  product_id,\n"
        "  FIRST(brand, TRUE) AS brand,\n"
        "  FIRST(list_price, TRUE) AS list_price,\n"
        "  FIRST(standard_cost, TRUE) AS standard_cost\n"
        "FROM filtered\n"
        "GROUP BY product_id"
    )

    views[prefix + "brand_highest_profit_margin"] = (
        f"CREATE OR REPLACE TEMP VIEW {prefix}brand_highest_profit_margin AS\n"
        "WITH margins AS (\n"
        f"  SELECT\n"
        "    brand,\n"
        "    (list_price - standard_cost) AS price_margin\n"
        f"  FROM {cleaned_view}\n"
        ")\n"
        "SELECT\n"
        "  brand,\n"
        "  MAX(price_margin) AS Max_price_margin\n"
        "FROM margins\n"
        "GROUP BY brand\n"
        "ORDER BY Max_price_margin DESC\n"
        "LIMIT 1"
    )

    views[prefix + "customer_transaction_counts"] = (
        f"CREATE OR REPLACE TEMP VIEW {prefix}customer_transaction_counts AS\n"
        f"SELECT\n"
        "  customer_id,\n"
        "  COUNT(transaction_id) AS transaction_count\n"
        f"FROM {cleaned_view}\n"
        "GROUP BY customer_id\n"
        "ORDER BY transaction_count DESC"
    )

    views[prefix + "top5_profitable_products"] = (
        f"CREATE OR REPLACE TEMP VIEW {prefix}top5_profitable_products AS\n"
        "WITH margins AS (\n"
        f"  SELECT\n"
        "    product_id,\n"
        "    brand,\n"
        "    product_line,\n"
        "    (list_price - standard_cost) AS profit_margin\n"
        f"  FROM {cleaned_view}\n"
        ")\n"
        "SELECT\n"
        "  product_id,\n"
        "  brand,\n"
        "  product_line,\n"
        "  MAX(profit_margin) AS Max_profit_margin\n"
        "FROM margins\n"
        "GROUP BY product_id, brand, product_line\n"
        "ORDER BY Max_profit_margin DESC\n"
        "LIMIT 5"
    )

    views[prefix + "customer_profiling"] = (
        f"CREATE OR REPLACE TEMP VIEW {prefix}customer_profiling AS\n"
        "WITH margins AS (\n"
        f"  SELECT\n"
        "    customer_id,\n"
        "    transaction_id,\n"
        "    list_price,\n"
        "    (list_price - standard_cost) AS Profit\n"
        f"  FROM {cleaned_view}\n"
        ")\n"
        "SELECT\n"
        "  customer_id,\n"
        "  COUNT(DISTINCT transaction_id) AS total_transactions,\n"
        "  SUM(list_price) AS total_amount_spent,\n"
        "  ROUND(AVG(Profit), 2) AS average_profit_per_transaction\n"
        "FROM margins\n"
        "GROUP BY customer_id\n"
        "ORDER BY total_amount_spent DESC"
    )

    views[prefix + "top5_product_lines_by_revenue_contribution"] = (
        f"CREATE OR REPLACE TEMP VIEW {prefix}top5_product_lines_by_revenue_contribution AS\n"
        "WITH revenue_by_line AS (\n"
        f"  SELECT\n"
        "    product_line,\n"
        "    SUM(list_price) AS total_revenue\n"
        f"  FROM {cleaned_view}\n"
        "  GROUP BY product_line\n"
        "),\n"
        "total_revenue AS (\n"
        "  SELECT SUM(total_revenue) AS total_revenue_all_products FROM revenue_by_line\n"
        ")\n"
        "SELECT\n"
        "  r.product_line,\n"
        "  r.total_revenue,\n"
        "  ROUND((r.total_revenue / t.total_revenue_all_products) * 100, 2) AS revenue_contribution_percent\n"
        "FROM revenue_by_line r\n"
        "CROSS JOIN total_revenue t\n"
        "ORDER BY r.total_revenue DESC\n"
        "LIMIT 5"
    )

    views[prefix + "customers_all_product_lines"] = (
        f"CREATE OR REPLACE TEMP VIEW {prefix}customers_all_product_lines AS\n"
        "WITH per_customer AS (\n"
        f"  SELECT\n"
        "    customer_id,\n"
        "    COUNT(DISTINCT product_line) AS num_of_lines_bought\n"
        f"  FROM {cleaned_view}\n"
        "  GROUP BY customer_id\n"
        "),\n"
        "overall AS (\n"
        f"  SELECT COUNT(DISTINCT product_line) AS distinct_product_lines FROM {cleaned_view}\n"
        ")\n"
        "SELECT p.customer_id\n"
        "FROM per_customer p\n"
        "CROSS JOIN overall o\n"
        "WHERE p.num_of_lines_bought = o.distinct_product_lines"
    )

    views[prefix + "total_sales_by_brand"] = (
        f"CREATE OR REPLACE TEMP VIEW {prefix}total_sales_by_brand AS\n"
        f"SELECT\n"
        "  brand,\n"
        "  SUM(list_price) AS total_sales\n"
        f"FROM {cleaned_view}\n"
        "GROUP BY brand\n"
        "ORDER BY total_sales DESC"
    )

    return views


def create_all_views(
    spark: Any,
    *,
    source_csv_path: str,
    raw_view: str = "raw_transactions",
    cleaned_view: str = "cleaned_transactions",
    cohort_counts_view: str = "cohort_counts_pivot",
    cohort_retention_view: str = "cohort_retention",
    insights_prefix: str = "insight_",
    max_months: int = 12,
    cohort_month_index_mode: str = "alteryx",
) -> None:
    """Create all temp views (Phase 1/2/3) inside a Databricks notebook.

    This requires a Databricks/Spark runtime. The module itself does not import pyspark
    so it can be imported in non-Spark environments for SQL generation.

    Example (Databricks notebook):

        from databricks_migration import create_all_views

        create_all_views(
            spark,
            source_csv_path="/dbfs/FileStore/transaction_dataset.csv",
        )

        display(spark.table("cohort_retention"))
        display(spark.table("insight_top5_profitable_products"))
    """

    df = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .csv(source_csv_path)
    )
    df.createOrReplaceTempView(raw_view)

    spark.sql(
        sql_clean_transactions_view(source_view=raw_view, cleaned_view=cleaned_view)
    )
    spark.sql(
        sql_cohort_counts_pivot_view(
            cleaned_view=cleaned_view,
            cohort_counts_view=cohort_counts_view,
            max_months=max_months,
            month_index_mode=cohort_month_index_mode,
        )
    )
    spark.sql(
        sql_cohort_retention_view(
            cohort_counts_view=cohort_counts_view,
            cohort_retention_view=cohort_retention_view,
            max_months=max_months,
        )
    )

    for _, stmt in sql_insights_views(
        cleaned_view=cleaned_view, prefix=insights_prefix
    ).items():
        spark.sql(stmt)
