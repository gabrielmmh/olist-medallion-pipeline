"""
Gold Layer Builder - Olist E-Commerce

Builds complete Gold layer (Star Schema) from Silver layer data.
Populates all dimensions first, then fact table.

Usage:
    python -m src.modeling.build_gold

Author: Colaborador A
Date: 2025-11-14
"""

import sys
from datetime import datetime
from pathlib import Path

# Add src to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from src.modeling.dimension_builder import (
    CustomerDimensionBuilder,
    ProductDimensionBuilder,
    SellerDimensionBuilder,
    DateDimensionBuilder,
    LocationDimensionBuilder,
    PaymentTypeDimensionBuilder,
)
from src.modeling.fact_builder import FactSalesBuilder


def main():
    """Main entry point for Gold layer build."""
    print("\n" + "=" * 80)
    print("  🌟 GOLD LAYER BUILD - OLIST E-COMMERCE STAR SCHEMA")
    print("=" * 80 + "\n")

    total_start = datetime.now()
    results = []

    # ========================================
    # Step 1: Build Dimensions
    # ========================================
    print("\n📊 STEP 1: Building Dimensions\n")

    dimensions = [
        ("dim_customer", CustomerDimensionBuilder()),
        ("dim_product", ProductDimensionBuilder()),
        ("dim_seller", SellerDimensionBuilder()),
        ("dim_date", DateDimensionBuilder()),
        ("dim_location", LocationDimensionBuilder()),
        ("dim_payment_type", PaymentTypeDimensionBuilder()),
    ]

    for name, builder in dimensions:
        print(f"\n{'─' * 80}")
        print(f"  Building {name}")
        print(f"{'─' * 80}")

        # Special handling for dim_date (needs year range)
        if name == "dim_date":
            result = builder.build(start_year=2016, end_year=2020)
        else:
            result = builder.build()

        results.append((name, result))

        if result.get("success"):
            records = result.get("records_loaded", 0)
            time_sec = result.get("execution_time", 0)
            print(f"✅ {name}: {records:,} records loaded in {time_sec:.2f}s")
        else:
            error = result.get("error", "Unknown error")
            print(f"❌ {name}: FAILED - {error}")

    # ========================================
    # Step 2: Build Fact Table
    # ========================================
    print("\n" + "=" * 80)
    print("📈 STEP 2: Building Fact Table")
    print("=" * 80 + "\n")

    print(f"{'─' * 80}")
    print(f"  Building fact_sales")
    print(f"{'─' * 80}")

    fact_builder = FactSalesBuilder()
    fact_result = fact_builder.build()
    results.append(("fact_sales", fact_result))

    if fact_result.get("success"):
        records = fact_result.get("records_loaded", 0)
        rejected = fact_result.get("records_rejected", 0)
        time_sec = fact_result.get("execution_time", 0)
        print(
            f"✅ fact_sales: {records:,} records loaded, {rejected} rejected in {time_sec:.2f}s"
        )
    else:
        error = fact_result.get("error", "Unknown error")
        print(f"❌ fact_sales: FAILED - {error}")

    # ========================================
    # Summary
    # ========================================
    total_time = (datetime.now() - total_start).total_seconds()

    print("\n" + "=" * 80)
    print("  📊 BUILD SUMMARY")
    print("=" * 80 + "\n")

    successful = sum(1 for _, r in results if r.get("success"))
    failed = len(results) - successful

    total_records = sum(
        r.get("records_loaded", 0) for _, r in results if r.get("success")
    )

    print(f"Total tables built: {len(results)}")
    print(f"✅ Successful: {successful}")
    print(f"❌ Failed: {failed}")
    print(f"📊 Total records loaded: {total_records:,}")
    print(f"⏱️  Total execution time: {total_time:.2f}s\n")

    if failed == 0:
        print("✅ Gold layer built successfully!\n")
        print("You can now run analytical queries on the Star Schema.")
        print("Example:")
        print("  docker-compose exec postgres psql -U olist -d olist_db")
        print("  SELECT COUNT(*) FROM gold.fact_sales;")
        print("  SELECT * FROM gold.dim_customer LIMIT 5;")
        return 0
    else:
        print("❌ Some tables failed to build. Check logs for details.\n")
        return 1


if __name__ == "__main__":
    sys.exit(main())
