"""
Unit Tests for Silver Layer Transformations

Tests data quality, transformations, and business rules for Silver layer.

Author: Colaborador A
Date: 2025-11-14
"""

import pytest
import sys
from pathlib import Path

# Add src to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from src.common.database import get_db


@pytest.fixture(scope="module")
def db():
    """Get database connection for tests."""
    return get_db()


class TestSilverSchema:
    """Test Silver schema and tables existence."""

    def test_silver_schema_exists(self, db):
        """Test that silver schema exists."""
        result = db.read_sql(
            """
            SELECT schema_name
            FROM information_schema.schemata
            WHERE schema_name = 'silver';
        """
        )
        assert len(result) == 1, "Silver schema should exist"

    def test_silver_tables_exist(self, db):
        """Test that all silver tables exist."""
        expected_tables = {
            "customers",
            "sellers",
            "products",
            "orders",
            "order_items",
            "order_payments",
            "order_reviews",
            "transformation_log",
            "data_quality_metrics",
        }

        result = db.read_sql(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'silver';
        """
        )

        actual_tables = set(result["table_name"].tolist())
        assert expected_tables.issubset(
            actual_tables
        ), f"Missing tables: {expected_tables - actual_tables}"


class TestCustomersTransformation:
    """Test customers transformation."""

    def test_customers_count(self, db):
        """Test customers table has records."""
        result = db.read_sql("SELECT COUNT(*) as count FROM silver.customers;")
        assert result["count"][0] > 0, "Customers table should have records"

    def test_no_null_customer_ids(self, db):
        """Test no null customer IDs."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM silver.customers
            WHERE customer_id IS NULL;
        """
        )
        assert result["count"][0] == 0, "No null customer IDs allowed"

    def test_state_format(self, db):
        """Test state codes are 2 characters uppercase."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM silver.customers
            WHERE LENGTH(customer_state) != 2
               OR customer_state != UPPER(customer_state);
        """
        )
        assert result["count"][0] == 0, "All states should be 2-char uppercase"

    def test_region_mapping(self, db):
        """Test region mapping is correct."""
        valid_regions = {"Norte", "Nordeste", "Sul", "Sudeste", "Centro-Oeste"}

        result = db.read_sql(
            """
            SELECT DISTINCT customer_region
            FROM silver.customers
            WHERE customer_region IS NOT NULL;
        """
        )

        actual_regions = set(result["customer_region"].tolist())
        assert actual_regions.issubset(
            valid_regions
        ), f"Invalid regions found: {actual_regions - valid_regions}"

    def test_no_duplicate_customers(self, db):
        """Test no duplicate customer IDs."""
        result = db.read_sql(
            """
            SELECT customer_id, COUNT(*) as count
            FROM silver.customers
            GROUP BY customer_id
            HAVING COUNT(*) > 1;
        """
        )
        assert len(result) == 0, "No duplicate customer IDs allowed"


class TestSellersTransformation:
    """Test sellers transformation."""

    def test_sellers_count(self, db):
        """Test sellers table has records."""
        result = db.read_sql("SELECT COUNT(*) as count FROM silver.sellers;")
        assert result["count"][0] > 0, "Sellers table should have records"

    def test_sellers_state_valid(self, db):
        """Test seller states are valid 2-char codes."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM silver.sellers
            WHERE LENGTH(seller_state) != 2;
        """
        )
        assert result["count"][0] == 0, "All seller states should be 2 characters"


class TestProductsTransformation:
    """Test products transformation."""

    def test_products_count(self, db):
        """Test products table has records."""
        result = db.read_sql("SELECT COUNT(*) as count FROM silver.products;")
        assert result["count"][0] > 0, "Products table should have records"

    def test_product_volume_calculation(self, db):
        """Test product volume is calculated correctly."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM silver.products
            WHERE product_length_cm > 0
              AND product_height_cm > 0
              AND product_width_cm > 0
              AND product_volume_cm3 != (product_length_cm * product_height_cm * product_width_cm);
        """
        )
        assert result["count"][0] == 0, "Product volume should be correctly calculated"

    def test_product_weight_kg_calculation(self, db):
        """Test product weight in kg is calculated correctly."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM silver.products
            WHERE product_weight_g > 0
              AND ABS(product_weight_kg - (product_weight_g / 1000.0)) > 0.001;
        """
        )
        assert result["count"][0] == 0, "Product weight_kg should equal weight_g/1000"

    def test_category_translation_exists(self, db):
        """Test that category translations exist."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM silver.products
            WHERE product_category_name IS NOT NULL
              AND product_category_name_english IS NULL;
        """
        )
        # Some categories may not have translations, but we should check
        # that most do (allowing up to 10% untranslated)
        total = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM silver.products
            WHERE product_category_name IS NOT NULL;
        """
        )["count"][0]

        untranslated = result["count"][0]
        translation_rate = (total - untranslated) / total if total > 0 else 0
        assert (
            translation_rate >= 0.90
        ), f"At least 90% of categories should have translations (current: {translation_rate:.2%})"


class TestOrdersTransformation:
    """Test orders transformation."""

    def test_orders_count(self, db):
        """Test orders table has records."""
        result = db.read_sql("SELECT COUNT(*) as count FROM silver.orders;")
        assert result["count"][0] > 0, "Orders table should have records"

    def test_order_status_valid(self, db):
        """Test order statuses are valid."""
        valid_statuses = {
            "delivered",
            "shipped",
            "canceled",
            "unavailable",
            "processing",
            "approved",
            "invoiced",
            "created",
        }

        result = db.read_sql(
            """
            SELECT DISTINCT order_status
            FROM silver.orders;
        """
        )

        actual_statuses = set(result["order_status"].tolist())
        assert actual_statuses.issubset(
            valid_statuses
        ), f"Invalid statuses found: {actual_statuses - valid_statuses}"

    def test_temporal_features_extraction(self, db):
        """Test that temporal features are extracted correctly."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM silver.orders
            WHERE order_year IS NULL
               OR order_month IS NULL
               OR order_quarter IS NULL
               OR order_day_of_week IS NULL;
        """
        )
        assert result["count"][0] == 0, "All orders should have temporal features"

    def test_delivery_metrics_logic(self, db):
        """Test delivery metrics are calculated correctly."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM silver.orders
            WHERE order_delivered_customer_date IS NOT NULL
              AND order_estimated_delivery_date IS NOT NULL
              AND ((delivery_vs_estimate > 0) != is_late_delivery);
        """
        )
        assert (
            result["count"][0] == 0
        ), "is_late_delivery should match delivery_vs_estimate > 0"

    def test_foreign_key_customers(self, db):
        """Test all orders reference valid customers."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM silver.orders o
            LEFT JOIN silver.customers c ON o.customer_id = c.customer_id
            WHERE c.customer_id IS NULL;
        """
        )
        assert result["count"][0] == 0, "All orders should reference valid customers"


class TestOrderItemsTransformation:
    """Test order items transformation."""

    def test_order_items_count(self, db):
        """Test order items table has records."""
        result = db.read_sql("SELECT COUNT(*) as count FROM silver.order_items;")
        assert result["count"][0] > 0, "Order items table should have records"

    def test_total_value_calculation(self, db):
        """Test total_value = price + freight_value."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM silver.order_items
            WHERE ABS(total_value - (price + freight_value)) > 0.01;
        """
        )
        assert result["count"][0] == 0, "total_value should equal price + freight_value"

    def test_price_positive(self, db):
        """Test that all prices are positive."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM silver.order_items
            WHERE price < 0;
        """
        )
        assert result["count"][0] == 0, "All prices should be >= 0"

    def test_foreign_key_orders(self, db):
        """Test all order items reference valid orders."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM silver.order_items oi
            LEFT JOIN silver.orders o ON oi.order_id = o.order_id
            WHERE o.order_id IS NULL;
        """
        )
        assert result["count"][0] == 0, "All order items should reference valid orders"

    def test_foreign_key_products(self, db):
        """Test all order items reference valid products."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM silver.order_items oi
            LEFT JOIN silver.products p ON oi.product_id = p.product_id
            WHERE p.product_id IS NULL;
        """
        )
        assert (
            result["count"][0] == 0
        ), "All order items should reference valid products"

    def test_foreign_key_sellers(self, db):
        """Test all order items reference valid sellers."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM silver.order_items oi
            LEFT JOIN silver.sellers s ON oi.seller_id = s.seller_id
            WHERE s.seller_id IS NULL;
        """
        )
        assert result["count"][0] == 0, "All order items should reference valid sellers"


class TestPaymentsTransformation:
    """Test payments transformation."""

    def test_payments_count(self, db):
        """Test payments table has records."""
        result = db.read_sql("SELECT COUNT(*) as count FROM silver.order_payments;")
        assert result["count"][0] > 0, "Payments table should have records"

    def test_payment_value_positive(self, db):
        """Test all payment values are positive."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM silver.order_payments
            WHERE payment_value <= 0;
        """
        )
        assert result["count"][0] == 0, "All payment values should be > 0"

    def test_payment_installments_positive(self, db):
        """Test all payment installments are positive."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM silver.order_payments
            WHERE payment_installments <= 0;
        """
        )
        assert result["count"][0] == 0, "All payment installments should be > 0"

    def test_payment_types_valid(self, db):
        """Test payment types are valid."""
        valid_types = {"credit_card", "boleto", "voucher", "debit_card", "not_defined"}

        result = db.read_sql(
            """
            SELECT DISTINCT payment_type
            FROM silver.order_payments;
        """
        )

        actual_types = set(result["payment_type"].tolist())
        assert actual_types.issubset(
            valid_types
        ), f"Invalid payment types found: {actual_types - valid_types}"

    def test_foreign_key_orders_payments(self, db):
        """Test all payments reference valid orders."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM silver.order_payments op
            LEFT JOIN silver.orders o ON op.order_id = o.order_id
            WHERE o.order_id IS NULL;
        """
        )
        assert result["count"][0] == 0, "All payments should reference valid orders"


class TestReviewsTransformation:
    """Test reviews transformation."""

    def test_reviews_count(self, db):
        """Test reviews table has records."""
        result = db.read_sql("SELECT COUNT(*) as count FROM silver.order_reviews;")
        assert result["count"][0] > 0, "Reviews table should have records"

    def test_review_score_range(self, db):
        """Test review scores are between 1 and 5."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM silver.order_reviews
            WHERE review_score NOT BETWEEN 1 AND 5;
        """
        )
        assert result["count"][0] == 0, "All review scores should be between 1 and 5"

    def test_has_comment_logic(self, db):
        """Test has_comment flag is correct."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM silver.order_reviews
            WHERE has_comment = TRUE
              AND review_comment_title IS NULL
              AND review_comment_message IS NULL;
        """
        )
        assert (
            result["count"][0] == 0
        ), "has_comment should only be TRUE if title or message exists"

    def test_comment_length_calculation(self, db):
        """Test comment_length is calculated correctly."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM silver.order_reviews
            WHERE review_comment_message IS NOT NULL
              AND comment_length != LENGTH(review_comment_message);
        """
        )
        assert result["count"][0] == 0, "comment_length should match message length"

    def test_foreign_key_orders_reviews(self, db):
        """Test all reviews reference valid orders."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM silver.order_reviews r
            LEFT JOIN silver.orders o ON r.order_id = o.order_id
            WHERE o.order_id IS NULL;
        """
        )
        assert result["count"][0] == 0, "All reviews should reference valid orders"


class TestTransformationLog:
    """Test transformation logging."""

    def test_transformation_log_has_records(self, db):
        """Test transformation log has records."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM silver.transformation_log;
        """
        )
        assert (
            result["count"][0] >= 7
        ), "Should have at least 7 transformation log entries"

    def test_all_transformations_successful(self, db):
        """Test most recent transformation run was successful."""
        # Get the 7 most recent transformations (one complete run)
        result = db.read_sql(
            """
            SELECT transformation_name, status
            FROM silver.transformation_log
            WHERE status != 'success'
            ORDER BY log_id DESC
            LIMIT 7;
        """
        )

        # If there are any failed transformations in the most recent 7, fail the test
        if len(result) > 0:
            # Check if they're recent (from the last run)
            all_recent = db.read_sql(
                """
                SELECT transformation_name, status, completed_at
                FROM silver.transformation_log
                ORDER BY log_id DESC
                LIMIT 7;
            """
            )

            # If any of the 7 most recent have failed status, that's a problem
            failed_recent = all_recent[all_recent["status"] != "success"]
            assert (
                len(failed_recent) == 0
            ), f"Most recent transformations should all be successful. Found: {failed_recent}"

    def test_transformation_metrics_valid(self, db):
        """Test transformation metrics are valid."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM silver.transformation_log
            WHERE records_read < 0
               OR records_written < 0
               OR records_rejected < 0
               OR execution_time_seconds < 0;
        """
        )
        assert (
            result["count"][0] == 0
        ), "All transformation metrics should be non-negative"

    def test_records_balance(self, db):
        """Test records_read >= records_written for all transformations."""
        # Note: Some transformations filter in SQL before reading (e.g., Payments),
        # so we only check that records_written + records_rejected <= records_read
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM silver.transformation_log
            WHERE records_written < 0
               OR records_rejected < 0
               OR records_read < 0
               OR (records_written + records_rejected) > records_read;
        """
        )
        assert (
            result["count"][0] == 0
        ), "records_written + records_rejected should not exceed records_read"


class TestDataQualityMetrics:
    """Test overall data quality across Silver layer."""

    def test_no_orphaned_order_items(self, db):
        """Test no order items without corresponding orders."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM silver.order_items oi
            LEFT JOIN silver.orders o ON oi.order_id = o.order_id
            WHERE o.order_id IS NULL;
        """
        )
        assert result["count"][0] == 0, "No orphaned order items"

    def test_no_orphaned_payments(self, db):
        """Test no payments without corresponding orders."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM silver.order_payments op
            LEFT JOIN silver.orders o ON op.order_id = o.order_id
            WHERE o.order_id IS NULL;
        """
        )
        assert result["count"][0] == 0, "No orphaned payments"

    def test_no_orphaned_reviews(self, db):
        """Test no reviews without corresponding orders."""
        result = db.read_sql(
            """
            SELECT COUNT(*) as count
            FROM silver.order_reviews r
            LEFT JOIN silver.orders o ON r.order_id = o.order_id
            WHERE o.order_id IS NULL;
        """
        )
        assert result["count"][0] == 0, "No orphaned reviews"

    def test_referential_integrity_complete(self, db):
        """Test complete referential integrity across all relationships."""
        checks = [
            (
                "Orders -> Customers",
                """
                SELECT COUNT(*) FROM silver.orders o
                LEFT JOIN silver.customers c ON o.customer_id = c.customer_id
                WHERE c.customer_id IS NULL
            """,
            ),
            (
                "Order Items -> Orders",
                """
                SELECT COUNT(*) FROM silver.order_items oi
                LEFT JOIN silver.orders o ON oi.order_id = o.order_id
                WHERE o.order_id IS NULL
            """,
            ),
            (
                "Order Items -> Products",
                """
                SELECT COUNT(*) FROM silver.order_items oi
                LEFT JOIN silver.products p ON oi.product_id = p.product_id
                WHERE p.product_id IS NULL
            """,
            ),
            (
                "Order Items -> Sellers",
                """
                SELECT COUNT(*) FROM silver.order_items oi
                LEFT JOIN silver.sellers s ON oi.seller_id = s.seller_id
                WHERE s.seller_id IS NULL
            """,
            ),
        ]

        for check_name, query in checks:
            result = db.read_sql(query)
            count = result.iloc[0, 0]
            assert (
                count == 0
            ), f"{check_name} referential integrity violated: {count} orphaned records"
