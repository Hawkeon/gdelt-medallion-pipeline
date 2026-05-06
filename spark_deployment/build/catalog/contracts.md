# Data Contracts

## Bronze Layer
- **Source**: GDELT Project v2
- **Format**: CSV (tab-separated) inside ZIP
- **Expectation**: 
    - 58 columns roughly.
    - Some lines might be malformed (checking logic needed).

## Silver Layer
- **Schema**: strictly 58 columns as defined in `GDELT_EVENTS_V2_SCHEMA`.
- **Primary Key**: `GlobalEventID` (must be unique).
- **Partition**: `event_date` (derived from `Day` column).
- **Quarantine**: Rows with != 58 columns or invalid types are moved to `silver_gdelt_events_bad_records`.

## Gold Layer
- **Schema**: Star schema (Dim/Fact).
- **SLA**: TBD.
