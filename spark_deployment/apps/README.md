# GDELT ETL Applications

This directory contains the entry points for the Spark jobs.

## Apps

1.  **fetch_masterfilelist.py**: Downloads the GDELT master file list and updates the manifest.
    ```bash
    spark-submit apps/fetch_masterfilelist.py
    ```

2.  **bronze_download_batch.py**: Downloads a specific batch from GDELT.
    ```bash
    spark-submit apps/bronze_download_batch.py --batch <YYYYMMDDHHMMSS>
    ```

3.  **silverize_events_merge.py**: Processes a downloaded batch, cleans it, and merges it into the Silver Delta table.
    ```bash
    spark-submit apps/silverize_events_merge.py --batch <YYYYMMDDHHMMSS>
    ```

4.  **build_gold_star.py**: (Placeholder) Builds the Gold layer.
    ```bash
    spark-submit apps/build_gold_star.py
    ```

## Running via Makefile

Use the provided `Makefile` in the root directory for standard operations.
