"""
Orchestration Module - Pipeline Orchestration

This module contains Prefect flows for the complete data pipeline
(Bronze → Silver → Gold).

Available flows (import from flows module directly):
    from src.orchestration.flows import (
        bronze_ingestion_flow,
        silver_transformation_flow,
        gold_modeling_flow,
        olist_pipeline_flow,
    )

Usage:
    python -m src.orchestration.flows --flow full
"""
