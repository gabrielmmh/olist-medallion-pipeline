"""
Orchestration Module - Pipeline Orchestration

This module contains orchestration for the complete data pipeline
(Bronze → Silver → Gold).
"""

from .pipeline import PipelineOrchestrator

__all__ = ["PipelineOrchestrator"]
