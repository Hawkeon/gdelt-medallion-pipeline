"""SchemaRegistry tests (task 2.2): resolve by column count.

Ground truth (spike 2026-08-29 + live sampling 2026-08-13..08-29):
- 58 cols: GDELT 2.0 events (no ADM2Code in geo blocks) — legacy
- 61 cols: current (ADM2Code added to Actor1/2/Action geo); live files
  already 61-col at 2026-08-13, the spike's 08-29 launch date was wrong
- 57 cols: never existed in the events export (old doc claim disproven by data)
"""
import polars as pl
import pytest
from pipeline.registry import REGISTRY, UnknownSchema, resolve_schema


def test_resolve_61_current():
    spec = resolve_schema(61)
    assert spec.schema_version == "v2_61cols"
    assert spec.column_count == 61
    assert len(spec.column_names) == 61
    # ADM2Code inserted between ADM1Code and Lat in every geo block.
    assert spec.column_names[39] == "Actor1Geo_ADM2Code"
    assert spec.column_names[47] == "Actor2Geo_ADM2Code"
    assert spec.column_names[55] == "ActionGeo_ADM2Code"
    assert spec.column_names[40] == "Actor1Geo_Lat"
    assert spec.column_names[60] == "SOURCEURL"


def test_resolve_58_legacy():
    spec = resolve_schema(58)
    assert spec.schema_version == "v2_58cols"
    assert len(spec.column_names) == 58
    assert "ADM2Code" not in " ".join(spec.column_names)
    # Same anchor columns, same order (geo blocks are 7 fields).
    assert spec.column_names[35] == "Actor1Geo_Type"
    assert spec.column_names[57] == "SOURCEURL"


def test_resolve_57_is_unknown_not_in_registry():
    # 57 was believed to be a GDELT 2.0 variant; real data (2013-2026)
    # shows events export never had 57 columns. Must resolve as unknown,
    # not to a fabricated schema.
    assert 57 not in REGISTRY
    with pytest.raises(UnknownSchema) as exc:
        resolve_schema(57)
    assert exc.value.column_count == 57


def test_resolve_unknown_column_count():
    with pytest.raises(UnknownSchema):
        resolve_schema(99)


def test_spec_carries_mapping_and_parser_mode():
    for count in (58, 61):
        spec = resolve_schema(count)
        assert spec.parser_mode == spec.schema_version
        # Numeric columns must be in the cast mapping.
        for col in ("GlobalEventID", "QuadClass", "NumMentions", "AvgTone"):
            assert col in spec.mapping


def test_mapping_types_every_column():
    # Live finding 2026-09-07: untyped-override columns were inferred per
    # batch by polars — an all-numeric ADM2Code batch wrote Int64 Parquet,
    # an alphanumeric one VARCHAR, and the mix broke whole-tree duckdb
    # reads ('MI163' -> BIGINT cast failure). Every column must be typed.
    for count in (58, 61):
        spec = resolve_schema(count)
        assert set(spec.mapping) == set(spec.column_names)
        for col in ("Actor1Name", "SOURCEURL", "Day"):
            assert col in spec.mapping  # string codes AND numerics explicit
        assert spec.mapping["GlobalEventID"] == pl.Int64
        if count == 61:  # 58-col legacy has no ADM2Code columns
            assert spec.mapping["Actor1Geo_ADM2Code"] == pl.Utf8
