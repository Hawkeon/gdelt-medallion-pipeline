"""SchemaRegistry (task 2.2): resolve GDELT events schema by column count.

Registry-driven resolve — no scattered `if len(columns)` branches in
callers. Ground truth from real GDELT files (spike 2026-08-29):

- 58 cols: GDELT 2.0 events, 2013-04 .. 2026-08-28 (geo blocks have
  7 fields: Type, FullName, CountryCode, ADM1Code, Lat, Long, FeatureID)
- 61 cols: current (ADM2Code inserted between ADM1Code and Lat in
  Actor1Geo, Actor2Geo, ActionGeo). Live sampling 2026-08-13 .. 08-29
  shows 61-col already at 08-13 — the spike's claimed 2026-08-29 launch
  date was wrong; the 58/61 boundary date stays unknown.
- 57 cols: does not exist in the events export — an old doc claim,
  disproven by sampling 2013-04 .. 2026-08 files. Resolves as unknown.

Unknown column counts resolve to the quarantine + drift path
(silverize.quarantine_unknown); they never silently parse with a
guessed schema.
"""
from dataclasses import dataclass

import polars as pl

# 61-col names (current). Indices: 0..60.
_NAMES_61 = (
    "GlobalEventID", "Day", "MonthYear", "Year", "FractionDate",
    "Actor1Code", "Actor1Name", "Actor1CountryCode", "Actor1KnownGroupCode",
    "Actor1EthnicCode", "Actor1Religion1Code", "Actor1Religion2Code",
    "Actor1Type1Code", "Actor1Type2Code", "Actor1Type3Code",
    "Actor2Code", "Actor2Name", "Actor2CountryCode", "Actor2KnownGroupCode",
    "Actor2EthnicCode", "Actor2Religion1Code", "Actor2Religion2Code",
    "Actor2Type1Code", "Actor2Type2Code", "Actor2Type3Code",
    "IsRootEvent", "EventCode", "EventBaseCode", "EventRootCode",
    "QuadClass", "GoldsteinScale", "NumMentions", "NumSources",
    "NumArticles", "AvgTone",
    "Actor1Geo_Type", "Actor1Geo_FullName", "Actor1Geo_CountryCode",
    "Actor1Geo_ADM1Code", "Actor1Geo_ADM2Code", "Actor1Geo_Lat",
    "Actor1Geo_Long", "Actor1Geo_FeatureID",
    "Actor2Geo_Type", "Actor2Geo_FullName", "Actor2Geo_CountryCode",
    "Actor2Geo_ADM1Code", "Actor2Geo_ADM2Code", "Actor2Geo_Lat",
    "Actor2Geo_Long", "Actor2Geo_FeatureID",
    "ActionGeo_Type", "ActionGeo_FullName", "ActionGeo_CountryCode",
    "ActionGeo_ADM1Code", "ActionGeo_ADM2Code", "ActionGeo_Lat",
    "ActionGeo_Long", "ActionGeo_FeatureID",
    "DATEADDED", "SOURCEURL",
)

# 58-col = 61-col minus the three ADM2Code columns.
_NAMES_58 = tuple(n for n in _NAMES_61 if not n.endswith("Geo_ADM2Code"))

_NUMERIC_TYPES: dict[str, pl.DataType] = {
    "GlobalEventID": pl.Int64,
    "Day": pl.Int32,
    "MonthYear": pl.Int32,
    "Year": pl.Int32,
    "FractionDate": pl.Float64,
    "IsRootEvent": pl.Int32,
    "QuadClass": pl.Int32,
    "GoldsteinScale": pl.Float64,
    "NumMentions": pl.Int32,
    "NumSources": pl.Int32,
    "NumArticles": pl.Int32,
    "AvgTone": pl.Float64,
    "Actor1Geo_Type": pl.Int32,
    "Actor1Geo_Lat": pl.Float64,
    "Actor1Geo_Long": pl.Float64,
    "Actor2Geo_Type": pl.Int32,
    "Actor2Geo_Lat": pl.Float64,
    "Actor2Geo_Long": pl.Float64,
    "ActionGeo_Type": pl.Int32,
    "ActionGeo_Lat": pl.Float64,
    "ActionGeo_Long": pl.Float64,
    "DATEADDED": pl.Int64,
}


@dataclass(frozen=True)
class SchemaSpec:
    """Resolved schema: version, column list, cast mapping, parser mode."""

    schema_version: str
    column_count: int
    column_names: tuple[str, ...]
    mapping: dict[str, pl.DataType]
    parser_mode: str


class UnknownSchema(Exception):
    """Column count matches no known schema — quarantine + drift path."""

    def __init__(self, column_count: int):
        self.column_count = column_count
        super().__init__(f"unknown GDELT events column count: {column_count}")


def _spec(version: str, names: tuple[str, ...]) -> SchemaSpec:
    # EVERY column typed — numerics as declared, everything else Utf8.
    # Untyped-override columns would be type-inferred per batch by
    # polars (read_csv), so an all-numeric ADM2Code batch writes Int64
    # Parquet and an alphanumeric one writes VARCHAR — mixed types in
    # one event_date partition broke every whole-tree duckdb read
    # (observed live 2026-09-07: 'MI163' -> BIGINT cast failure).
    mapping = {
        name: _NUMERIC_TYPES.get(name, pl.Utf8) for name in names
    }
    return SchemaSpec(
        schema_version=version,
        column_count=len(names),
        column_names=names,
        mapping=mapping,
        parser_mode=version,
    )


REGISTRY: dict[int, SchemaSpec] = {
    58: _spec("v2_58cols", _NAMES_58),
    61: _spec("v2_61cols", _NAMES_61),
}


def resolve_schema(column_count: int) -> SchemaSpec:
    """Resolve schema by column count; raise UnknownSchema when not registered."""
    spec = REGISTRY.get(column_count)
    if spec is None:
        raise UnknownSchema(column_count)
    return spec
