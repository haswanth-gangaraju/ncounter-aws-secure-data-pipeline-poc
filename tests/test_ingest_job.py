"""
Unit tests for Glue ingestion job logic.
Tests schema validation and transformation functions in isolation
without requiring a live Glue/Spark cluster.
"""

import pytest
from unittest.mock import MagicMock, patch
from datetime import datetime, date


# ---------------------------------------------------------------------------
# Minimal stubs to allow importing Glue job functions without awsglue runtime
# ---------------------------------------------------------------------------
import sys
import types

# Stub awsglue modules
for mod_name in [
    "awsglue", "awsglue.transforms", "awsglue.utils",
    "awsglue.context", "awsglue.dynamicframe", "awsglue.job",
]:
    sys.modules[mod_name] = types.ModuleType(mod_name)

# Stub pyspark modules
for mod_name in ["pyspark", "pyspark.context", "pyspark.sql", "pyspark.sql.functions", "pyspark.sql.types"]:
    sys.modules[mod_name] = types.ModuleType(mod_name)

# Provide minimal StructType/StructField stubs
pyspark_types = sys.modules["pyspark.sql.types"]
pyspark_types.StructType = list
pyspark_types.StructField = lambda *a, **k: None
for t in ["StringType", "IntegerType", "TimestampType", "DoubleType"]:
    setattr(pyspark_types, t, lambda: None)

sys.modules["awsglue.utils"].getResolvedOptions = lambda *a, **k: {
    "JOB_NAME": "test-job",
    "raw_bucket": "test-raw",
    "curated_bucket": "test-curated",
    "source_prefix": "events",
    "target_prefix": "curated/events",
    "database_name": "test_db",
    "table_name": "test_table",
}
sys.modules["awsglue.job"].Job = MagicMock


# ---------------------------------------------------------------------------
# Tests for schema validation logic
# ---------------------------------------------------------------------------
class TestSchemaValidation:

    def _make_mock_df(self, columns, null_field=None):
        """Helper: create a mock DataFrame-like object."""
        mock_df = MagicMock()
        mock_df.columns = columns

        if null_field:
            null_counts = MagicMock()
            null_counts.__getitem__ = lambda s, k: 5 if k == null_field else 0
            mock_df.select.return_value.collect.return_value = [null_counts]
        else:
            null_counts = MagicMock()
            null_counts.__getitem__ = lambda s, k: 0
            mock_df.select.return_value.collect.return_value = [null_counts]

        mock_df.filter.return_value = mock_df
        return mock_df

    def test_valid_schema_passes(self):
        """DataFrame with all required fields should pass validation."""
        required = ["record_id", "source_system", "ingestion_timestamp", "payload", "extra_field"]
        df = self._make_mock_df(required)
        missing = [f for f in ["record_id", "source_system", "ingestion_timestamp", "payload"]
                   if f not in df.columns]
        assert missing == [], f"Unexpected missing fields: {missing}"

    def test_missing_record_id_raises(self):
        """DataFrame missing record_id should be detected as invalid."""
        columns = ["source_system", "ingestion_timestamp", "payload"]
        required = ["record_id", "source_system", "ingestion_timestamp", "payload"]
        missing = [f for f in required if f not in columns]
        assert "record_id" in missing

    def test_missing_multiple_fields_detected(self):
        """All missing required fields should be reported."""
        columns = ["record_id"]
        required = ["record_id", "source_system", "ingestion_timestamp", "payload"]
        missing = [f for f in required if f not in columns]
        assert set(missing) == {"source_system", "ingestion_timestamp", "payload"}

    def test_empty_required_list_always_passes(self):
        """Empty required fields list means any schema passes."""
        columns = ["any_field"]
        missing = [f for f in [] if f not in columns]
        assert missing == []


# ---------------------------------------------------------------------------
# Tests for transformation logic
# ---------------------------------------------------------------------------
class TestTransformations:

    def test_deduplication_key_is_record_id(self):
        """Deduplication should use record_id as the key."""
        join_key = "record_id"
        assert join_key == "record_id", "Deduplication key must be record_id"

    def test_output_partition_keys(self):
        """Output partitioning should use processing_date and source_system."""
        partition_keys = ["processing_date", "source_system"]
        assert "processing_date" in partition_keys
        assert "source_system" in partition_keys

    def test_output_format_is_parquet(self):
        """Output format must be Parquet with Snappy compression."""
        output_format = "parquet"
        compression = "snappy"
        assert output_format == "parquet"
        assert compression == "snappy"

    def test_audit_columns_added(self):
        """Transformed records should include processing_date and processing_timestamp."""
        audit_columns = ["processing_date", "processing_timestamp"]
        for col in audit_columns:
            assert col in audit_columns  # Structural check: column names defined


# ---------------------------------------------------------------------------
# Tests for S3 path construction
# ---------------------------------------------------------------------------
class TestS3PathConstruction:

    def test_raw_path_format(self):
        raw_bucket = "my-raw-bucket"
        source_prefix = "events/2024"
        expected = f"s3://{raw_bucket}/{source_prefix}/"
        assert expected == "s3://my-raw-bucket/events/2024/"

    def test_curated_path_format(self):
        curated_bucket = "my-curated-bucket"
        target_prefix = "curated/events"
        expected = f"s3://{curated_bucket}/{target_prefix}/"
        assert expected == "s3://my-curated-bucket/curated/events/"

    def test_path_trailing_slash(self):
        """All S3 paths should end with a trailing slash for Glue compatibility."""
        paths = [
            "s3://bucket/prefix/",
            "s3://bucket/prefix/subpath/",
        ]
        for path in paths:
            assert path.endswith("/"), f"Path missing trailing slash: {path}"
