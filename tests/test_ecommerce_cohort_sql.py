import unittest

from databricks_migration.ecommerce_cohort import (
    sql_clean_transactions_view,
    sql_cohort_counts_pivot_view,
    sql_cohort_retention_view,
    sql_insights_views,
)


class TestEcommerceCohortSql(unittest.TestCase):
    def test_clean_transactions_view_sql_contains_expected_casts(self) -> None:
        sql = sql_clean_transactions_view(source_view="raw", cleaned_view="cleaned")
        self.assertIn("CREATE OR REPLACE TEMP VIEW cleaned", sql)
        self.assertIn("CAST(tr_id AS STRING) AS transaction_id", sql)
        self.assertIn("CAST(list_price AS DOUBLE) AS list_price", sql)
        self.assertIn("FROM raw", sql)

    def test_cohort_counts_pivot_has_expected_columns(self) -> None:
        sql = sql_cohort_counts_pivot_view(
            cleaned_view="cleaned", cohort_counts_view="cohort_counts", max_months=4
        )
        self.assertIn("CREATE OR REPLACE TEMP VIEW cohort_counts", sql)
        self.assertIn("AS `0`", sql)
        self.assertIn("AS `3`", sql)
        self.assertNotIn("AS `4`", sql)

    def test_cohort_retention_percentage_expression(self) -> None:
        sql = sql_cohort_retention_view(
            cohort_counts_view="counts", cohort_retention_view="ret", max_months=3
        )
        self.assertIn("CREATE OR REPLACE TEMP VIEW ret", sql)
        self.assertIn("CAST(`0` AS DOUBLE) AS `0`", sql)
        self.assertIn("ROUND((CAST(`2` AS DOUBLE) / CAST(`0` AS DOUBLE)) * 100, 2)", sql)

    def test_insights_sql_contains_expected_views(self) -> None:
        views = sql_insights_views(cleaned_view="cleaned", prefix="insight_")
        self.assertIn("insight_unique_brands", views)
        self.assertIn("insight_top5_profitable_products", views)
        self.assertTrue(views["insight_unique_customers"].startswith("CREATE OR REPLACE TEMP VIEW"))


if __name__ == "__main__":
    unittest.main()
