"""
Tests for Gold Layer (Star Schema)

Tests for dimension tables, fact table, referential integrity,
and data quality in the Gold layer.

Author: Colaborador A
Date: 2025-11-14
"""

import sys
from pathlib import Path

import pytest

# Add src to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from src.common.database import DatabaseConnection


@pytest.fixture(scope="module")
def db():
    """Database connection fixture."""
    return DatabaseConnection()


class TestGoldSchema:
    """Test Gold schema exists and has correct tables."""

    def test_gold_schema_exists(self, db):
        """Test Gold schema exists."""
        result = db.read_sql(
            """
            SELECT schema_name
            FROM information_schema.schemata
            WHERE schema_name = 'gold';
        """
        )
        assert len(result) == 1, "Gold schema should exist"

    def test_gold_tables_exist(self, db):
        """Test all Gold tables exist."""
        expected_tables = [
            "dim_customer",
            "dim_product",
            "dim_seller",
            "dim_date",
            "dim_location",
            "dim_payment_type",
            "fact_sales",
            "load_log",
            "data_quality_metrics",
        ]

        result = db.read_sql(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'gold'
            ORDER BY table_name;
        """
        )

        actual_tables = result["table_name"].tolist()

        for table in expected_tables:
            assert table in actual_tables, f"Table gold.{table} should exist"


class TestDimensionCustomer:
    """Test dim_customer dimension."""

    def test_customer_has_records(self, db):
        """Test dim_customer has records."""
        result = db.read_sql("SELECT COUNT(*) as count FROM gold.dim_customer;")
        assert result["count"][0] > 0, "dim_customer should have records"

    def test_customer_primary_key_unique(self, db):
        """Test customer_key is unique."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as total, COUNT(DISTINCT customer_key) as unique_keys
            FROM gold.dim_customer;
        """
        )
        assert (
            result["total"][0] == result["unique_keys"][0]
        ), "customer_key should be unique"

    def test_customer_natural_key_unique(self, db):
        """Test customer_id natural key is unique."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as total, COUNT(DISTINCT customer_id) as unique_ids
            FROM gold.dim_customer;
        """
        )
        assert (
            result["total"][0] == result["unique_ids"][0]
        ), "customer_id natural key should be unique"

    def test_customer_no_nulls_in_key(self, db):
        """Test no NULL values in customer_key."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM gold.dim_customer
            WHERE customer_key IS NULL OR customer_id IS NULL;
        """
        )
        assert (
            result["count"][0] == 0
        ), "customer_key and customer_id should not be NULL"

    def test_customer_regions_valid(self, db):
        """Test customer regions are valid."""
        result = db.read_sql(
            """
            SELECT DISTINCT customer_region
            FROM gold.dim_customer
            WHERE customer_region IS NOT NULL
            ORDER BY customer_region;
        """
        )
        valid_regions = {"Norte", "Nordeste", "Sul", "Sudeste", "Centro-Oeste"}
        actual_regions = set(result["customer_region"].tolist())
        assert actual_regions.issubset(
            valid_regions
        ), f"All regions should be valid. Found: {actual_regions}"


class TestDimensionProduct:
    """Test dim_product dimension."""

    def test_product_has_records(self, db):
        """Test dim_product has records."""
        result = db.read_sql("SELECT COUNT(*) as count FROM gold.dim_product;")
        assert result["count"][0] > 0, "dim_product should have records"

    def test_product_primary_key_unique(self, db):
        """Test product_key is unique."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as total, COUNT(DISTINCT product_key) as unique_keys
            FROM gold.dim_product;
        """
        )
        assert (
            result["total"][0] == result["unique_keys"][0]
        ), "product_key should be unique"

    def test_product_volume_calculated(self, db):
        """Test product volume is calculated correctly."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM gold.dim_product
            WHERE product_length_cm > 0
              AND product_height_cm > 0
              AND product_width_cm > 0
              AND product_volume_cm3 != (product_length_cm * product_height_cm * product_width_cm);
        """
        )
        assert (
            result["count"][0] == 0
        ), "product_volume_cm3 should equal length * height * width"


class TestDimensionSeller:
    """Test dim_seller dimension."""

    def test_seller_has_records(self, db):
        """Test dim_seller has records."""
        result = db.read_sql("SELECT COUNT(*) as count FROM gold.dim_seller;")
        assert result["count"][0] > 0, "dim_seller should have records"

    def test_seller_primary_key_unique(self, db):
        """Test seller_key is unique."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as total, COUNT(DISTINCT seller_key) as unique_keys
            FROM gold.dim_seller;
        """
        )
        assert (
            result["total"][0] == result["unique_keys"][0]
        ), "seller_key should be unique"


class TestDimensionDate:
    """Test dim_date dimension."""

    def test_date_has_records(self, db):
        """Test dim_date has records."""
        result = db.read_sql("SELECT COUNT(*) as count FROM gold.dim_date;")
        assert result["count"][0] > 0, "dim_date should have records"

    def test_date_covers_expected_range(self, db):
        """Test dim_date covers expected year range (2016-2020)."""
        result = db.read_sql(
            """
            SELECT MIN(year) as min_year, MAX(year) as max_year
            FROM gold.dim_date;
        """
        )
        assert result["min_year"][0] == 2016, "dim_date should start at 2016"
        assert result["max_year"][0] == 2020, "dim_date should end at 2020"

    def test_date_key_format_valid(self, db):
        """Test date_key is in YYYYMMDD format."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM gold.dim_date
            WHERE date_key < 20160101 OR date_key > 20201231;
        """
        )
        assert (
            result["count"][0] == 0
        ), "All date_keys should be between 20160101 and 20201231"

    def test_date_key_unique(self, db):
        """Test date_key is unique."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as total, COUNT(DISTINCT date_key) as unique_keys
            FROM gold.dim_date;
        """
        )
        assert (
            result["total"][0] == result["unique_keys"][0]
        ), "date_key should be unique"

    def test_date_weekend_flag_correct(self, db):
        """Test is_weekend flag is correctly set (Saturday=5, Sunday=6)."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM gold.dim_date
            WHERE (day_of_week IN (5, 6) AND is_weekend = FALSE)
               OR (day_of_week NOT IN (5, 6) AND is_weekend = TRUE);
        """
        )
        assert (
            result["count"][0] == 0
        ), "is_weekend should be TRUE only for Saturday and Sunday"


class TestDimensionLocation:
    """Test dim_location dimension."""

    def test_location_has_records(self, db):
        """Test dim_location has records."""
        result = db.read_sql("SELECT COUNT(*) as count FROM gold.dim_location;")
        assert result["count"][0] > 0, "dim_location should have records"

    def test_location_city_state_unique(self, db):
        """Test (city, state) combination is unique."""
        result = db.read_sql(
            """
            SELECT city, state, COUNT(*) as count
            FROM gold.dim_location
            GROUP BY city, state
            HAVING COUNT(*) > 1;
        """
        )
        assert len(result) == 0, "(city, state) combination should be unique"

    def test_location_regions_valid(self, db):
        """Test location regions are valid."""
        result = db.read_sql(
            """
            SELECT DISTINCT region
            FROM gold.dim_location
            WHERE region IS NOT NULL
            ORDER BY region;
        """
        )
        valid_regions = {"Norte", "Nordeste", "Sul", "Sudeste", "Centro-Oeste"}
        actual_regions = set(result["region"].tolist())
        assert actual_regions.issubset(
            valid_regions
        ), f"All regions should be valid. Found: {actual_regions}"


class TestDimensionPaymentType:
    """Test dim_payment_type dimension."""

    def test_payment_type_has_records(self, db):
        """Test dim_payment_type has records."""
        result = db.read_sql("SELECT COUNT(*) as count FROM gold.dim_payment_type;")
        assert result["count"][0] > 0, "dim_payment_type should have records"

    def test_payment_type_unique_combinations(self, db):
        """Test (payment_type, payment_installments) is unique."""
        result = db.read_sql(
            """
            SELECT payment_type, payment_installments, COUNT(*) as count
            FROM gold.dim_payment_type
            GROUP BY payment_type, payment_installments
            HAVING COUNT(*) > 1;
        """
        )
        assert len(result) == 0, "(payment_type, payment_installments) should be unique"

    def test_payment_types_valid(self, db):
        """Test payment types are valid."""
        result = db.read_sql(
            """
            SELECT DISTINCT payment_type
            FROM gold.dim_payment_type
            ORDER BY payment_type;
        """
        )
        valid_types = {"credit_card", "boleto", "voucher", "debit_card", "not_defined"}
        actual_types = set(result["payment_type"].tolist())
        assert actual_types.issubset(
            valid_types
        ), f"All payment types should be valid. Found: {actual_types}"


class TestFactSales:
    """Test fact_sales table."""

    def test_fact_sales_has_records(self, db):
        """Test fact_sales has records."""
        result = db.read_sql("SELECT COUNT(*) as count FROM gold.fact_sales;")
        assert result["count"][0] > 0, "fact_sales should have records"

    def test_fact_sales_natural_key_unique(self, db):
        """Test (order_id, order_item_id) is unique."""
        result = db.read_sql(
            """
            SELECT order_id, order_item_id, COUNT(*) as count
            FROM gold.fact_sales
            GROUP BY order_id, order_item_id
            HAVING COUNT(*) > 1;
        """
        )
        assert (
            len(result) == 0
        ), "(order_id, order_item_id) should be unique in fact_sales"

    def test_fact_sales_no_null_foreign_keys(self, db):
        """Test no NULL values in required foreign keys."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM gold.fact_sales
            WHERE customer_key IS NULL
               OR product_key IS NULL
               OR seller_key IS NULL
               OR order_date_key IS NULL
               OR location_key IS NULL
               OR payment_type_key IS NULL;
        """
        )
        assert result["count"][0] == 0, "Required foreign keys should not be NULL"

    def test_fact_sales_metrics_positive(self, db):
        """Test sales metrics are positive."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM gold.fact_sales
            WHERE item_price < 0
               OR freight_value < 0
               OR total_item_value < 0
               OR payment_value < 0;
        """
        )
        assert result["count"][0] == 0, "All monetary values should be non-negative"

    def test_fact_sales_review_score_valid(self, db):
        """Test review scores are between 1 and 5."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM gold.fact_sales
            WHERE review_score IS NOT NULL
              AND (review_score < 1 OR review_score > 5);
        """
        )
        assert result["count"][0] == 0, "Review scores should be between 1 and 5"

    def test_fact_sales_order_status_valid(self, db):
        """Test order status values are valid."""
        result = db.read_sql(
            """
            SELECT DISTINCT order_status
            FROM gold.fact_sales
            ORDER BY order_status;
        """
        )
        valid_statuses = {"delivered", "shipped", "invoiced"}
        actual_statuses = set(result["order_status"].tolist())
        assert actual_statuses.issubset(
            valid_statuses
        ), f"Order statuses should be valid (delivered/shipped/invoiced). Found: {actual_statuses}"


class TestReferentialIntegrity:
    """Test referential integrity between fact and dimensions."""

    def test_all_customer_keys_valid(self, db):
        """Test all customer_key values reference valid customers."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM gold.fact_sales f
            LEFT JOIN gold.dim_customer c ON f.customer_key = c.customer_key
            WHERE c.customer_key IS NULL;
        """
        )
        assert (
            result["count"][0] == 0
        ), "All customer_keys should reference valid customers"

    def test_all_product_keys_valid(self, db):
        """Test all product_key values reference valid products."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM gold.fact_sales f
            LEFT JOIN gold.dim_product p ON f.product_key = p.product_key
            WHERE p.product_key IS NULL;
        """
        )
        assert (
            result["count"][0] == 0
        ), "All product_keys should reference valid products"

    def test_all_seller_keys_valid(self, db):
        """Test all seller_key values reference valid sellers."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM gold.fact_sales f
            LEFT JOIN gold.dim_seller s ON f.seller_key = s.seller_key
            WHERE s.seller_key IS NULL;
        """
        )
        assert result["count"][0] == 0, "All seller_keys should reference valid sellers"

    def test_all_location_keys_valid(self, db):
        """Test all location_key values reference valid locations."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM gold.fact_sales f
            LEFT JOIN gold.dim_location l ON f.location_key = l.location_key
            WHERE l.location_key IS NULL;
        """
        )
        assert (
            result["count"][0] == 0
        ), "All location_keys should reference valid locations"

    def test_all_payment_type_keys_valid(self, db):
        """Test all payment_type_key values reference valid payment types."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM gold.fact_sales f
            LEFT JOIN gold.dim_payment_type pt ON f.payment_type_key = pt.payment_type_key
            WHERE pt.payment_type_key IS NULL;
        """
        )
        assert (
            result["count"][0] == 0
        ), "All payment_type_keys should reference valid payment types"

    def test_all_order_date_keys_valid(self, db):
        """Test all order_date_key values reference valid dates."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM gold.fact_sales f
            LEFT JOIN gold.dim_date d ON f.order_date_key = d.date_key
            WHERE d.date_key IS NULL;
        """
        )
        assert (
            result["count"][0] == 0
        ), "All order_date_keys should reference valid dates"


class TestLoadLogging:
    """Test Gold layer load logging."""

    def test_load_log_has_records(self, db):
        """Test load_log has records."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM gold.load_log;
        """
        )
        assert (
            result["count"][0] >= 7
        ), "Should have at least 7 load log entries (6 dimensions + 1 fact)"

    def test_recent_loads_successful(self, db):
        """Test most recent successful loads exist."""
        # Get the most recent 7 load records (6 dimensions + 1 fact)
        result = db.read_sql(
            """
            SELECT table_name, status, started_at
            FROM gold.load_log
            ORDER BY load_id DESC
            LIMIT 7;
        """
        )

        # Count successful loads in the most recent batch
        successful_count = (result["status"] == "success").sum()

        assert successful_count >= 6, (
            f"Most recent loads should have at least 6 successful. "
            f"Found {successful_count} successful out of 7: {result[['table_name', 'status']].to_dict('records')}"
        )

    def test_load_metrics_valid(self, db):
        """Test load metrics are valid."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM gold.load_log
            WHERE records_loaded < 0
               OR records_updated < 0
               OR records_rejected < 0
               OR execution_time_seconds < 0;
        """
        )
        assert result["count"][0] == 0, "All load metrics should be non-negative"


class TestDataQuality:
    """Test overall data quality in Gold layer."""

    def test_fact_count_matches_silver(self, db):
        """Test fact_sales count is close to silver.order_items count."""
        result = db.read_sql(
            """
            SELECT
                (SELECT COUNT(*) FROM gold.fact_sales) as gold_count,
                (SELECT COUNT(*) FROM silver.order_items oi
                 JOIN silver.orders o ON oi.order_id = o.order_id
                 WHERE o.order_status IN ('delivered', 'shipped', 'invoiced')
                   AND oi.price > 0) as silver_count;
        """
        )

        gold_count = result["gold_count"][0]
        silver_count = result["silver_count"][0]

        # Allow small difference due to rejected records
        diff_pct = abs(gold_count - silver_count) / silver_count * 100

        assert diff_pct < 1.0, (
            f"fact_sales count should be close to Silver order_items. "
            f"Gold: {gold_count}, Silver: {silver_count}, Diff: {diff_pct:.2f}%"
        )

    def test_total_revenue_positive(self, db):
        """Test total revenue is positive."""
        result = db.read_sql(
            """
            SELECT SUM(payment_value) as total_revenue
            FROM gold.fact_sales;
        """
        )
        assert result["total_revenue"][0] > 0, "Total revenue should be positive"

    def test_avg_review_score_reasonable(self, db):
        """Test average review score is reasonable (between 1 and 5)."""
        result = db.read_sql(
            """
            SELECT AVG(review_score) as avg_score
            FROM gold.fact_sales
            WHERE review_score IS NOT NULL;
        """
        )
        avg_score = result["avg_score"][0]
        assert (
            1 <= avg_score <= 5
        ), f"Average review score should be between 1 and 5. Got: {avg_score}"


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
