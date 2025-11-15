"""
Unit tests for Bronze layer ingestion module.

Tests cover:
- CSV validation
- Data reading and deduplication
- Database insertion
- Error handling

Run with: pytest tests/test_ingestion.py -v
"""

import pytest
import pandas as pd
from pathlib import Path
from unittest.mock import Mock, patch, MagicMock

from src.ingestion.ingest_olist import BronzeIngestion, IngestionResult
from src.ingestion.validators import ValidationResult


@pytest.fixture
def mock_db():
    """Mock database connection."""
    with patch("src.ingestion.ingest_olist.get_db") as mock:
        db_instance = Mock()
        db_instance.insert_dataframe = Mock(return_value=100)
        db_instance.get_row_count = Mock(return_value=100)
        mock.return_value = db_instance
        yield db_instance


@pytest.fixture
def sample_dataframe():
    """Create a sample DataFrame for testing."""
    return pd.DataFrame(
        {
            "customer_id": ["c1", "c2", "c3"],
            "customer_unique_id": ["u1", "u2", "u3"],
            "customer_zip_code_prefix": ["12345", "23456", "34567"],
            "customer_city": ["City1", "City2", "City3"],
            "customer_state": ["SP", "RJ", "MG"],
        }
    )


@pytest.fixture
def sample_reviews_with_duplicates():
    """Create a sample reviews DataFrame with duplicates."""
    return pd.DataFrame(
        {
            "review_id": ["r1", "r2", "r1", "r3"],  # r1 is duplicate
            "order_id": ["o1", "o2", "o1", "o3"],
            "review_score": [5, 4, 5, 3],
            "review_comment_title": [None, "Good", None, "OK"],
            "review_comment_message": ["Great!", None, "Great!", None],
            "review_creation_date": [
                "2018-01-01",
                "2018-01-02",
                "2018-01-01",
                "2018-01-03",
            ],
            "review_answer_timestamp": [
                "2018-01-02",
                "2018-01-03",
                "2018-01-02",
                "2018-01-04",
            ],
        }
    )


class TestBronzeIngestion:
    """Test suite for BronzeIngestion class."""

    def test_initialization(self, mock_db):
        """Test that BronzeIngestion initializes correctly."""
        ingestion = BronzeIngestion(data_dir=Path("data/raw"))

        assert ingestion.data_dir == Path("data/raw")
        assert ingestion.db is not None
        assert ingestion.logger is not None
        assert len(ingestion.DATASET_MAPPINGS) == 9

    def test_dataset_mappings(self, mock_db):
        """Test that all expected datasets are mapped."""
        ingestion = BronzeIngestion()

        expected_files = [
            "olist_customers_dataset.csv",
            "olist_geolocation_dataset.csv",
            "olist_order_items_dataset.csv",
            "olist_order_payments_dataset.csv",
            "olist_order_reviews_dataset.csv",
            "olist_orders_dataset.csv",
            "olist_products_dataset.csv",
            "olist_sellers_dataset.csv",
            "product_category_name_translation.csv",
        ]

        for file in expected_files:
            assert file in ingestion.DATASET_MAPPINGS
            assert "table" in ingestion.DATASET_MAPPINGS[file]
            assert "dataset" in ingestion.DATASET_MAPPINGS[file]

    @patch("src.ingestion.ingest_olist.validate_csv_file")
    def test_validate_csv_success(self, mock_validate, mock_db):
        """Test successful CSV validation."""
        ingestion = BronzeIngestion()

        # Mock successful validation
        mock_validate.return_value = ValidationResult(
            is_valid=True, errors=[], warnings=[], records_validated=100
        )

        result = ingestion.validate_csv(Path("test.csv"), "customers")

        assert result.is_valid
        assert len(result.errors) == 0
        assert result.records_validated == 100

    @patch("src.ingestion.ingest_olist.validate_csv_file")
    def test_validate_csv_with_errors(self, mock_validate, mock_db):
        """Test CSV validation with errors."""
        ingestion = BronzeIngestion()

        # Mock validation with errors
        mock_validate.return_value = ValidationResult(
            is_valid=False,
            errors=["Missing required column: customer_id"],
            warnings=[],
            records_validated=0,
        )

        result = ingestion.validate_csv(Path("test.csv"), "customers")

        assert not result.is_valid
        assert len(result.errors) == 1
        assert "customer_id" in result.errors[0]

    def test_read_csv_without_duplicates(self, mock_db, sample_dataframe, tmp_path):
        """Test reading CSV without duplicates."""
        ingestion = BronzeIngestion()

        # Create temporary CSV file
        csv_file = tmp_path / "test.csv"
        sample_dataframe.to_csv(csv_file, index=False)

        df = ingestion.read_csv(csv_file, dataset_name="customers")

        assert len(df) == 3
        assert list(df.columns) == list(sample_dataframe.columns)

    def test_read_csv_with_duplicates_reviews(
        self, mock_db, sample_reviews_with_duplicates, tmp_path
    ):
        """Test reading reviews CSV with duplicate removal."""
        ingestion = BronzeIngestion()

        # Create temporary CSV file
        csv_file = tmp_path / "reviews.csv"
        sample_reviews_with_duplicates.to_csv(csv_file, index=False)

        df = ingestion.read_csv(csv_file, dataset_name="order_reviews")

        # Should remove 1 duplicate (r1)
        assert len(df) == 3  # Original 4 rows - 1 duplicate
        assert df["review_id"].nunique() == 3
        assert not df["review_id"].duplicated().any()

    def test_insert_to_database(self, mock_db, sample_dataframe):
        """Test database insertion."""
        ingestion = BronzeIngestion()
        mock_db.insert_dataframe.return_value = 3

        rows_inserted = ingestion.insert_to_database(
            df=sample_dataframe, table_name="raw_customers", dataset_name="customers"
        )

        assert rows_inserted == 3
        mock_db.insert_dataframe.assert_called_once()

        # Check call arguments
        call_args = mock_db.insert_dataframe.call_args
        assert call_args.kwargs["table_name"] == "raw_customers"
        assert call_args.kwargs["schema"] == "bronze"
        assert call_args.kwargs["if_exists"] == "append"

    def test_insert_to_database_reviews_small_chunks(
        self, mock_db, sample_reviews_with_duplicates
    ):
        """Test that reviews use smaller chunk size."""
        ingestion = BronzeIngestion()
        mock_db.insert_dataframe.return_value = 3

        ingestion.insert_to_database(
            df=sample_reviews_with_duplicates,
            table_name="raw_order_reviews",
            dataset_name="order_reviews",
        )

        # Check that chunksize is 100 for reviews
        call_args = mock_db.insert_dataframe.call_args
        assert call_args.kwargs["chunksize"] == 100

    def test_ingest_dataset_file_not_found(self, mock_db):
        """Test ingestion with missing file."""
        ingestion = BronzeIngestion(data_dir=Path("/nonexistent"))

        result = ingestion.ingest_dataset("olist_customers_dataset.csv")

        assert not result.success
        assert "File not found" in result.error_message

    def test_ingest_dataset_unknown_file(self, mock_db):
        """Test ingestion with unknown CSV file."""
        ingestion = BronzeIngestion()

        result = ingestion.ingest_dataset("unknown_file.csv")

        assert not result.success
        assert "Unknown CSV file" in result.error_message

    @patch("src.ingestion.ingest_olist.validate_csv_file")
    def test_ingest_dataset_validation_failure(self, mock_validate, mock_db, tmp_path):
        """Test ingestion stops on validation failure."""
        ingestion = BronzeIngestion(data_dir=tmp_path)

        # Create dummy CSV
        csv_file = tmp_path / "olist_customers_dataset.csv"
        pd.DataFrame({"col1": [1, 2, 3]}).to_csv(csv_file, index=False)

        # Mock validation failure
        mock_validate.return_value = ValidationResult(
            is_valid=False,
            errors=["Validation error"],
            warnings=[],
            records_validated=0,
        )

        result = ingestion.ingest_dataset("olist_customers_dataset.csv", validate=True)

        assert not result.success
        assert result.error_message == "Validation failed"
        assert len(result.validation_errors) == 1

    def test_ingestion_result_model(self):
        """Test IngestionResult Pydantic model."""
        result = IngestionResult(
            dataset_name="customers",
            success=True,
            records_read=100,
            records_inserted=100,
            execution_time_seconds=5.5,
        )

        assert result.dataset_name == "customers"
        assert result.success
        assert result.records_read == 100
        assert result.records_inserted == 100
        assert result.execution_time_seconds == 5.5
        assert result.validation_errors == []
        assert result.error_message is None


class TestIntegration:
    """Integration tests (require database connection)."""

    @pytest.mark.integration
    def test_full_ingestion_workflow(self):
        """
        Full integration test - requires running PostgreSQL.

        Run with: pytest tests/test_ingestion.py::TestIntegration::test_full_ingestion_workflow -v -m integration
        """
        pytest.skip("Integration test - requires database setup")


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
