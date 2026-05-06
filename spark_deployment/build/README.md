# Build Modules Guide

This directory (`build/`) contains the core logic for the GDELT Data Engineering pipeline. It follows an **Asset + IO Manager** pattern, inspired by modern data engineering frameworks but implemented implementation-agnostic (pure Python + Spark).

## Directory Structure

```
build/
├── assets/       # implementation of business logic for each layer (Bronze/Silver/Gold)
├── catalog/      # configuration of assets (paths, metadata) and contracts
├── io/           # abstraction of storage interactions (FS, Delta, Manifest)
├── quality/      # data quality checks and quarantine logic
├── schemas/      # Spark StructTypes for data validation
└── utils/        # shared helpers (http, parsing, spark)
```

---

## 1. Catalog (`build/catalog`)
Centralized definition of data assets.
- **`assets.yaml`**: A YAML registry mapping logical asset names (e.g., `silver_gdelt_events`) to physical properties like S3/Local paths, formats, and partition keys.
- **`contracts.md`**: Human-readable documentation of the expected data shape and quality rules for each layer.

## 2. IO (`build/io`)
Manages reading and writing data, abstracting the "how" and "where".
- **`base.py`**: Abstract base class `IOManager` defining the interface (`read`, `write`, `exists`).
- **`local_fs.py`**: `LocalFSIOManager` for handling raw files (ZIP, CSV) on the local filesystem. Handles directory creation and unzipping.
- **`delta_io.py`**: `DeltaIOManager` wrapping Spark and Delta Lake operations.
    - `write(...)`: Saves DataFrames as Delta tables.
    - `merge(...)`: critical for Upserts (deduplication) using `WHEN MATCHED UPDATE / WHEN NOT MATCHED INSERT`.
- **`manifest.py`**: `ManifestStore` specialized IO for checking which batches have been downloaded. It uses a Delta table to track `url`, `status`, and `downloaded_at`.

## 3. Utils (`build/utils`)
Low-level helper functions.
- **`http.py`**: `get_request_session()` provides a robust `requests.Session` with automatic retries for flaky GDELT endpoints.
- **`parsing.py`**: logic to extract timestamps from URLs (e.g., `20150218230000` from `...export.CSV.zip`).
- **`spark_session.py`**: `get_spark_session()` factory that ensures the SparkSession is correctly configured with Delta Lake extensions and catalog.

## 4. Schemas (`build/schemas`)
- **`gdelt_events.py`**: Defines `GDELT_EVENTS_V2_SCHEMA`, the strict 58-61 column `StructType` for GDELT 2.0. This is the source of truth for the Silver layer.

## 5. Quality (`build/quality`)
- **`checks.py`**: `check_column_count` adds an `n_fields` column to raw data to detect malformed CSV lines.
- **`quarantine.py`**: `QuarantineManager` providing a standard way to write "bad records" (e.g., wrong column count) to a separate Delta table (`events_bad_records`) for later manual inspection, keeping the main pipeline clean.

## 6. Assets (`build/assets`)
Higher-level business logic functions. These are "Pure Data Functions" that take a SparkSession and params, and perform end-to-end transformations.
- **`bronze_assets.py`**:
    - `fetch_master_file_list`: downloads the master list, parses it, and updates the Manifest table.
    - `download_batch`: checks manifest, downloads ZIP, unpacks to `data/bronze/...`, and updates manifest status.
- **`silver_assets.py`**:
    - `silverize_batch`:
        1. Reads Bronze CSV as *Text* (to avoid schema enforcement drops).
        2. Splits by tab and counts columns.
        3. Quarantines rows with != 61 columns.
        4. Casts valid rows to `GDELT_EVENTS_V2_SCHEMA`.
        5. Handles NULLs and Type Conversions.
        6. **Merges** into Silver Delta table on `GlobalEventID`.
- **`gold_assets.py`**:
    - Scaffolding for creating Dimension and Fact tables from Silver data.

---

## How it comes together

The **Apps** (`apps/*.py`) act as thin controllers:
1. They instantiate a `SparkSession` (via `utils`).
2. They map command-line arguments (like `batch_ts`) to file paths.
3. They call a function in `build.assets` to do the work.

**Example Flow (`silverize_events_merge.py`):**
```python
# 1. Setup
spark = get_spark_session("Silverize")

# 2. Call Logic
silverize_batch(
    spark, 
    batch_ts="20240101120000",
    bronze_base_path="/opt/spark/data/bronze/...",
    silver_delta_path="/opt/spark/data/silver/..."
)
# Inside silverize_batch:
# -> Uses `quality` to check columns
# -> Uses `schemas` to apply types
# -> Uses `io.delta_io` to Merge
```
