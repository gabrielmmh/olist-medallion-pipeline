#!/usr/bin/env python3
"""
Initialize RabbitMQ Infrastructure

Creates all queues, exchanges, and bindings defined in config/queues.yaml.

Usage:
    python scripts/init_rabbitmq.py

Requirements:
    - RabbitMQ server running and accessible
    - config/queues.yaml configuration file

Author: Colaborador A
Date: 2025-11-20
"""

import sys
from pathlib import Path

# Add src to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from src.common.rabbitmq import initialize_queues


def main():
    """Main entry point."""
    print("=" * 80)
    print("🐰 Initializing RabbitMQ Infrastructure")
    print("=" * 80)
    print()

    try:
        # Initialize from config
        initialize_queues(config_path="config/queues.yaml")

        print()
        print("=" * 80)
        print("✅ RabbitMQ Infrastructure Initialized Successfully!")
        print("=" * 80)
        print()
        print("Access RabbitMQ Management UI:")
        print("  URL: http://localhost:15672")
        print("  User: olist")
        print("  Password: olist123")
        print()
        print("Queues created:")
        print("  Bronze:")
        print("    - bronze.ingestion.tasks")
        print("    - bronze.completed.events")
        print("    - bronze.failed.dlq")
        print("  Silver:")
        print("    - silver.transformation.tasks")
        print("    - silver.completed.events")
        print("    - silver.failed.dlq")
        print("  Gold:")
        print("    - gold.dimension.tasks")
        print("    - gold.fact.tasks")
        print("    - gold.completed.events")
        print("    - gold.failed.dlq")
        print()
        sys.exit(0)

    except FileNotFoundError:
        print("❌ Error: config/queues.yaml not found")
        print("   Make sure you're running from the project root directory")
        sys.exit(1)

    except Exception as e:
        print(f"❌ Error initializing RabbitMQ: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)


if __name__ == "__main__":
    main()
