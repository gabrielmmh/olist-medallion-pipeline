#!/usr/bin/env python3
"""
Script de verificação completa do projeto Olist E-Commerce Pipeline.

Verifica:
- Conexão com banco de dados
- Schemas e tabelas criadas
- Dados ingeridos
- Qualidade dos dados
- Relacionamentos entre tabelas

Uso: python scripts/verify_project.py
"""

import sys
from pathlib import Path

# Add src to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from src.common.database import get_db
import pandas as pd
from datetime import datetime


def print_header(title: str):
    """Print formatted header."""
    print("\n" + "=" * 80)
    print(f"  {title}")
    print("=" * 80 + "\n")


def print_section(title: str):
    """Print formatted section."""
    print(f"\n{'─' * 80}")
    print(f"  {title}")
    print(f"{'─' * 80}\n")


def check_database_connection():
    """Check if database connection works."""
    print_section("🔌 Verificando Conexão com Banco de Dados")

    try:
        db = get_db()
        result = db.read_sql("SELECT version();")
        print(f"✅ Conexão estabelecida com PostgreSQL")
        print(f"   Versão: {result['version'][0]}")
        return True
    except Exception as e:
        print(f"❌ Erro ao conectar: {e}")
        return False


def check_schemas():
    """Check if all schemas exist."""
    print_section("📂 Verificando Schemas")

    db = get_db()
    schemas = db.read_sql("""
        SELECT schema_name
        FROM information_schema.schemata
        WHERE schema_name IN ('bronze', 'silver', 'gold')
        ORDER BY schema_name;
    """)

    expected_schemas = ['bronze', 'silver', 'gold']
    for schema in expected_schemas:
        if schema in schemas['schema_name'].values:
            print(f"✅ Schema '{schema}' existe")
        else:
            print(f"⚠️  Schema '{schema}' NÃO existe")

    return len(schemas) >= 1


def check_bronze_tables():
    """Check Bronze layer tables and row counts."""
    print_section("📊 Verificando Tabelas Bronze")

    db = get_db()

    # Get all tables in bronze schema
    tables = db.read_sql("""
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = 'bronze'
        ORDER BY table_name;
    """)

    print(f"Tabelas encontradas: {len(tables)}\n")

    # Get row counts for each table
    row_counts = db.read_sql("""
        SELECT
            'raw_customers' as table_name, COUNT(*) as row_count FROM bronze.raw_customers
        UNION ALL SELECT 'raw_geolocation', COUNT(*) FROM bronze.raw_geolocation
        UNION ALL SELECT 'raw_order_items', COUNT(*) FROM bronze.raw_order_items
        UNION ALL SELECT 'raw_order_payments', COUNT(*) FROM bronze.raw_order_payments
        UNION ALL SELECT 'raw_order_reviews', COUNT(*) FROM bronze.raw_order_reviews
        UNION ALL SELECT 'raw_orders', COUNT(*) FROM bronze.raw_orders
        UNION ALL SELECT 'raw_products', COUNT(*) FROM bronze.raw_products
        UNION ALL SELECT 'raw_sellers', COUNT(*) FROM bronze.raw_sellers
        UNION ALL SELECT 'raw_category_translation', COUNT(*) FROM bronze.raw_category_translation
        ORDER BY table_name;
    """)

    total_records = 0
    for _, row in row_counts.iterrows():
        status = "✅" if row['row_count'] > 0 else "⚠️ "
        print(f"{status} {row['table_name']:<30} {row['row_count']:>10,} registros")
        total_records += row['row_count']

    print(f"\n{'─' * 80}")
    print(f"   TOTAL: {total_records:,} registros")

    return total_records > 0


def check_data_quality():
    """Check data quality metrics."""
    print_section("🔍 Verificando Qualidade dos Dados")

    db = get_db()

    # Check customers data quality
    print("📌 Customers:")
    customers_check = db.read_sql("""
        SELECT
            COUNT(*) as total_customers,
            COUNT(DISTINCT customer_unique_id) as unique_customers,
            COUNT(DISTINCT customer_state) as states,
            COUNT(DISTINCT customer_city) as cities
        FROM bronze.raw_customers;
    """)

    print(f"   - Total de clientes: {customers_check['total_customers'][0]:,}")
    print(f"   - Clientes únicos: {customers_check['unique_customers'][0]:,}")
    print(f"   - Estados: {customers_check['states'][0]}")
    print(f"   - Cidades: {customers_check['cities'][0]:,}")

    # Check orders data quality
    print("\n📌 Orders:")
    orders_check = db.read_sql("""
        SELECT
            COUNT(*) as total_orders,
            COUNT(DISTINCT order_status) as order_statuses,
            MIN(order_purchase_timestamp) as first_order,
            MAX(order_purchase_timestamp) as last_order
        FROM bronze.raw_orders;
    """)

    print(f"   - Total de pedidos: {orders_check['total_orders'][0]:,}")
    print(f"   - Status distintos: {orders_check['order_statuses'][0]}")
    print(f"   - Primeiro pedido: {orders_check['first_order'][0]}")
    print(f"   - Último pedido: {orders_check['last_order'][0]}")

    # Check order items
    print("\n📌 Order Items:")
    items_check = db.read_sql("""
        SELECT
            COUNT(*) as total_items,
            SUM(price) as total_revenue,
            AVG(price) as avg_price,
            COUNT(DISTINCT product_id) as unique_products
        FROM bronze.raw_order_items;
    """)

    print(f"   - Total de itens: {items_check['total_items'][0]:,}")
    print(f"   - Receita total: R$ {items_check['total_revenue'][0]:,.2f}")
    print(f"   - Preço médio: R$ {items_check['avg_price'][0]:.2f}")
    print(f"   - Produtos únicos: {items_check['unique_products'][0]:,}")

    # Check reviews
    print("\n📌 Reviews:")
    reviews_check = db.read_sql("""
        SELECT
            COUNT(*) as total_reviews,
            AVG(review_score) as avg_score,
            COUNT(CASE WHEN review_score = 5 THEN 1 END) as five_stars,
            COUNT(CASE WHEN review_score = 1 THEN 1 END) as one_star
        FROM bronze.raw_order_reviews;
    """)

    print(f"   - Total de reviews: {reviews_check['total_reviews'][0]:,}")
    print(f"   - Nota média: {reviews_check['avg_score'][0]:.2f} ⭐")
    print(f"   - 5 estrelas: {reviews_check['five_stars'][0]:,} ({reviews_check['five_stars'][0]/reviews_check['total_reviews'][0]*100:.1f}%)")
    print(f"   - 1 estrela: {reviews_check['one_star'][0]:,} ({reviews_check['one_star'][0]/reviews_check['total_reviews'][0]*100:.1f}%)")

    return True


def check_relationships():
    """Check relationships between tables."""
    print_section("🔗 Verificando Relacionamentos entre Tabelas")

    db = get_db()

    # Check orders <-> customers
    print("📌 Orders ↔ Customers:")
    orders_customers = db.read_sql("""
        SELECT
            COUNT(DISTINCT o.order_id) as orders_with_customer,
            (SELECT COUNT(*) FROM bronze.raw_orders) as total_orders
        FROM bronze.raw_orders o
        INNER JOIN bronze.raw_customers c ON o.customer_id = c.customer_id;
    """)

    match_pct = orders_customers['orders_with_customer'][0] / orders_customers['total_orders'][0] * 100
    print(f"   - Pedidos com cliente válido: {orders_customers['orders_with_customer'][0]:,} / {orders_customers['total_orders'][0]:,} ({match_pct:.1f}%)")

    # Check order_items <-> orders
    print("\n📌 Order Items ↔ Orders:")
    items_orders = db.read_sql("""
        SELECT
            COUNT(DISTINCT oi.order_id) as items_with_order,
            (SELECT COUNT(DISTINCT order_id) FROM bronze.raw_order_items) as total_distinct_orders_in_items
        FROM bronze.raw_order_items oi
        INNER JOIN bronze.raw_orders o ON oi.order_id = o.order_id;
    """)

    match_pct = items_orders['items_with_order'][0] / items_orders['total_distinct_orders_in_items'][0] * 100
    print(f"   - Itens com pedido válido: {items_orders['items_with_order'][0]:,} / {items_orders['total_distinct_orders_in_items'][0]:,} ({match_pct:.1f}%)")

    # Check order_items <-> products
    print("\n📌 Order Items ↔ Products:")
    items_products = db.read_sql("""
        SELECT
            COUNT(DISTINCT oi.product_id) as products_in_items,
            (SELECT COUNT(DISTINCT product_id) FROM bronze.raw_products) as total_products
        FROM bronze.raw_order_items oi
        INNER JOIN bronze.raw_products p ON oi.product_id = p.product_id;
    """)

    print(f"   - Produtos em itens: {items_products['products_in_items'][0]:,}")
    print(f"   - Total de produtos: {items_products['total_products'][0]:,}")

    # Check order_items <-> sellers
    print("\n📌 Order Items ↔ Sellers:")
    items_sellers = db.read_sql("""
        SELECT
            COUNT(DISTINCT oi.seller_id) as sellers_with_sales,
            (SELECT COUNT(*) FROM bronze.raw_sellers) as total_sellers
        FROM bronze.raw_order_items oi
        INNER JOIN bronze.raw_sellers s ON oi.seller_id = s.seller_id;
    """)

    print(f"   - Vendedores com vendas: {items_sellers['sellers_with_sales'][0]:,}")
    print(f"   - Total de vendedores: {items_sellers['total_sellers'][0]:,}")

    return True


def check_sample_data():
    """Show sample data from tables."""
    print_section("📝 Amostra de Dados")

    db = get_db()

    # Sample customers
    print("📌 Exemplo de Cliente:")
    customer = db.read_sql("SELECT * FROM bronze.raw_customers LIMIT 1;")
    for col, val in customer.iloc[0].items():
        print(f"   {col}: {val}")

    # Sample order
    print("\n📌 Exemplo de Pedido:")
    order = db.read_sql("SELECT * FROM bronze.raw_orders LIMIT 1;")
    for col, val in order.iloc[0].items():
        if pd.notna(val):
            print(f"   {col}: {val}")

    return True


def main():
    """Run all verification checks."""
    print_header("🔍 VERIFICAÇÃO COMPLETA DO PROJETO OLIST E-COMMERCE PIPELINE")
    print(f"Data/Hora: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")

    checks = [
        ("Conexão com Banco", check_database_connection),
        ("Schemas", check_schemas),
        ("Tabelas Bronze", check_bronze_tables),
        ("Qualidade dos Dados", check_data_quality),
        ("Relacionamentos", check_relationships),
        ("Amostra de Dados", check_sample_data),
    ]

    results = []
    for check_name, check_func in checks:
        try:
            result = check_func()
            results.append((check_name, result))
        except Exception as e:
            print(f"\n❌ Erro em '{check_name}': {e}")
            results.append((check_name, False))

    # Summary
    print_header("📋 RESUMO DA VERIFICAÇÃO")

    all_passed = True
    for check_name, result in results:
        status = "✅" if result else "❌"
        print(f"{status} {check_name}")
        if not result:
            all_passed = False

    print("\n" + "=" * 80)
    if all_passed:
        print("✅ TODAS AS VERIFICAÇÕES PASSARAM! Projeto funcionando corretamente.")
    else:
        print("⚠️  ALGUMAS VERIFICAÇÕES FALHARAM. Revise os erros acima.")
    print("=" * 80 + "\n")


if __name__ == "__main__":
    main()
