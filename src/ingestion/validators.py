"""
Data validation module for Bronze layer ingestion.

Validates schema and data quality of raw CSV files before loading to database.
"""

from typing import List, Dict, Any, Optional
from pathlib import Path

import pandas as pd
from pydantic import BaseModel, validator, ValidationError


class ValidationResult(BaseModel):
    """Result of data validation."""

    is_valid: bool
    errors: List[str] = []
    warnings: List[str] = []
    records_validated: int = 0
    records_passed: int = 0
    records_failed: int = 0

    def add_error(self, error: str):
        """Add an error message."""
        self.errors.append(error)
        self.is_valid = False

    def add_warning(self, warning: str):
        """Add a warning message."""
        self.warnings.append(warning)


class CSVValidator:
    """Validates CSV files before ingestion."""

    # Expected columns for each dataset
    SCHEMA_DEFINITIONS = {
        "customers": [
            "customer_id",
            "customer_unique_id",
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state",
        ],
        "geolocation": [
            "geolocation_zip_code_prefix",
            "geolocation_lat",
            "geolocation_lng",
            "geolocation_city",
            "geolocation_state",
        ],
        "order_items": [
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "shipping_limit_date",
            "price",
            "freight_value",
        ],
        "order_payments": [
            "order_id",
            "payment_sequential",
            "payment_type",
            "payment_installments",
            "payment_value",
        ],
        "order_reviews": [
            "review_id",
            "order_id",
            "review_score",
            "review_comment_title",
            "review_comment_message",
            "review_creation_date",
            "review_answer_timestamp",
        ],
        "orders": [
            "order_id",
            "customer_id",
            "order_status",
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
        ],
        "products": [
            "product_id",
            "product_category_name",
            "product_name_lenght",
            "product_description_lenght",
            "product_photos_qty",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
        ],
        "sellers": [
            "seller_id",
            "seller_zip_code_prefix",
            "seller_city",
            "seller_state",
        ],
        "category_translation": [
            "product_category_name",
            "product_category_name_english",
        ],
    }

    # Required columns (cannot be null)
    REQUIRED_COLUMNS = {
        "customers": ["customer_id", "customer_unique_id"],
        "order_items": ["order_id", "order_item_id", "product_id", "seller_id"],
        "orders": ["order_id", "customer_id"],
        "products": ["product_id"],
        "sellers": ["seller_id"],
        "category_translation": [
            "product_category_name",
            "product_category_name_english",
        ],
    }

    def __init__(self, dataset_name: str):
        """
        Initialize validator for a specific dataset.

        Args:
            dataset_name: Name of the dataset to validate

        Example:
            >>> validator = CSVValidator("customers")
        """
        self.dataset_name = dataset_name
        self.expected_columns = self.SCHEMA_DEFINITIONS.get(dataset_name, [])
        self.required_columns = self.REQUIRED_COLUMNS.get(dataset_name, [])

    def validate_file_exists(self, file_path: Path) -> ValidationResult:
        """
        Validate that file exists and is readable.

        Args:
            file_path: Path to CSV file

        Returns:
            ValidationResult with file existence check
        """
        result = ValidationResult(is_valid=True)

        if not file_path.exists():
            result.add_error(f"File not found: {file_path}")
            return result

        if not file_path.is_file():
            result.add_error(f"Path is not a file: {file_path}")
            return result

        if file_path.stat().st_size == 0:
            result.add_error(f"File is empty: {file_path}")
            return result

        return result

    def validate_schema(self, df: pd.DataFrame) -> ValidationResult:
        """
        Validate DataFrame schema against expected columns.

        Args:
            df: pandas DataFrame to validate

        Returns:
            ValidationResult with schema validation results
        """
        result = ValidationResult(is_valid=True, records_validated=len(df))

        if self.expected_columns:
            # Check for missing columns
            missing_cols = set(self.expected_columns) - set(df.columns)
            if missing_cols:
                result.add_error(f"Missing required columns: {', '.join(missing_cols)}")

            # Check for extra columns (warning, not error)
            extra_cols = set(df.columns) - set(self.expected_columns)
            if extra_cols:
                result.add_warning(
                    f"Extra columns found (will be ignored): {', '.join(extra_cols)}"
                )

        return result

    def validate_required_fields(self, df: pd.DataFrame) -> ValidationResult:
        """
        Validate that required fields are not null.

        Args:
            df: pandas DataFrame to validate

        Returns:
            ValidationResult with required field validation results
        """
        result = ValidationResult(is_valid=True, records_validated=len(df))

        for col in self.required_columns:
            if col in df.columns:
                null_count = df[col].isnull().sum()
                if null_count > 0:
                    result.add_error(
                        f"Column '{col}' has {null_count} null values (required field)"
                    )

        return result

    def validate_data_types(self, df: pd.DataFrame) -> ValidationResult:
        """
        Validate basic data types (optional, basic checks).

        Args:
            df: pandas DataFrame to validate

        Returns:
            ValidationResult with data type validation results
        """
        result = ValidationResult(is_valid=True, records_validated=len(df))

        # Check for price/value columns (should be numeric)
        numeric_cols = ["price", "freight_value", "payment_value"]
        for col in numeric_cols:
            if col in df.columns:
                try:
                    pd.to_numeric(df[col], errors="coerce")
                except Exception as e:
                    result.add_warning(
                        f"Column '{col}' may have invalid numeric values"
                    )

        return result

    def validate_dataframe(
        self,
        df: pd.DataFrame,
        check_types: bool = True,
        check_required: bool = True,
    ) -> ValidationResult:
        """
        Run all validations on a DataFrame.

        Args:
            df: pandas DataFrame to validate
            check_types: Whether to check data types
            check_required: Whether to check required fields

        Returns:
            Combined ValidationResult
        """
        results = [
            self.validate_schema(df),
        ]

        if check_required:
            results.append(self.validate_required_fields(df))

        if check_types:
            results.append(self.validate_data_types(df))

        # Combine results
        combined = ValidationResult(is_valid=True, records_validated=len(df))

        for r in results:
            if not r.is_valid:
                combined.is_valid = False
            combined.errors.extend(r.errors)
            combined.warnings.extend(r.warnings)

        combined.records_passed = len(df) if combined.is_valid else 0
        combined.records_failed = len(df) if not combined.is_valid else 0

        return combined


def validate_csv_file(
    file_path: Path,
    dataset_name: str,
    sample_size: Optional[int] = None,
) -> ValidationResult:
    """
    Validate a CSV file before ingestion.

    Args:
        file_path: Path to CSV file
        dataset_name: Name of the dataset (e.g., 'customers', 'orders')
        sample_size: Number of rows to validate (None = all rows)

    Returns:
        ValidationResult with all validation results

    Example:
        >>> result = validate_csv_file(Path("customers.csv"), "customers")
        >>> if result.is_valid:
        ...     print("Validation passed!")
    """
    validator = CSVValidator(dataset_name)

    # Check file exists
    file_check = validator.validate_file_exists(file_path)
    if not file_check.is_valid:
        return file_check

    # Read CSV
    try:
        if sample_size:
            df = pd.read_csv(file_path, nrows=sample_size)
        else:
            df = pd.read_csv(file_path)
    except Exception as e:
        result = ValidationResult(is_valid=False)
        result.add_error(f"Failed to read CSV file: {str(e)}")
        return result

    # Validate DataFrame
    return validator.validate_dataframe(df)
