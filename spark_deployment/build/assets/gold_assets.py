"""Gold: build star schema from Silver Delta. Idempotent merge on surrogate keys."""
import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from ..io.delta_io import DeltaIOManager

logger = logging.getLogger(__name__)


def build_star_schema(spark: SparkSession, silver_path: str, gold_base_path: str, min_batch_ts: int = 0) -> None:
    logger.info("--- Building Gold Layer ---")
    io = DeltaIOManager(spark)
    if not io.exists(silver_path):
        logger.warning("Silver table missing, skipping.")
        return

    silver = io.read(silver_path)
    if min_batch_ts > 0:
        silver = silver.filter(col("batch_ts") >= min_batch_ts)

    # dim_actor
    actor_cols = ["Actor1Code", "Actor1Name", "Actor1CountryCode", "Actor1Religion1Code", "Actor1Type1Code"]
    dim_actor_aliases = ["ActorCode", "ActorName", "CountryCode", "ReligionCode", "TypeCode"]
    a1 = silver.select([c for c in actor_cols]).toDF(*dim_actor_aliases).filter(col("ActorCode").isNotNull())
    actor_cols_2 = ["Actor2Code", "Actor2Name", "Actor2CountryCode", "Actor2Religion1Code", "Actor2Type2Code"]
    a2 = silver.select([c for c in actor_cols_2]).toDF(*dim_actor_aliases).filter(col("ActorCode").isNotNull())
    dim_actor = a1.unionByName(a2).dropDuplicates(["ActorCode"])
    _merge_dim(io, dim_actor, f"{gold_base_path}/dim_actor", "ActorCode")

    # dim_geography
    geo_cols = ["ActionGeo_FeatureID", "ActionGeo_Type", "ActionGeo_FullName", "ActionGeo_CountryCode", "ActionGeo_Lat", "ActionGeo_Long"]
    geo_aliases = ["Geo_FeatureID", "Geo_Type", "Geo_FullName", "Geo_CountryCode", "Geo_Lat", "Geo_Long"]
    g_action = silver.select(geo_cols).toDF(*geo_aliases).filter(col("Geo_FeatureID").isNotNull())
    g1_cols = ["Actor1Geo_FeatureID", "Actor1Geo_Type", "Actor1Geo_FullName", "Actor1Geo_CountryCode", "Actor1Geo_Lat", "Actor1Geo_Long"]
    g1 = silver.select(g1_cols).toDF(*geo_aliases).filter(col("Geo_FeatureID").isNotNull())
    g2_cols = ["Actor2Geo_FeatureID", "Actor2Geo_Type", "Actor2Geo_FullName", "Actor2Geo_CountryCode", "Actor2Geo_Lat", "Actor2Geo_Long"]
    g2 = silver.select(g2_cols).toDF(*geo_aliases).filter(col("Geo_FeatureID").isNotNull())
    dim_geo = g_action.unionByName(g1).unionByName(g2).dropDuplicates(["Geo_FeatureID"])
    _merge_dim(io, dim_geo, f"{gold_base_path}/dim_geography", "Geo_FeatureID",
               update_cols=["Geo_Type", "Geo_FullName", "Geo_CountryCode", "Geo_Lat", "Geo_Long"])

    # fact_events
    fact = silver.select(
        "GlobalEventID", "event_date", "EventCode",
        "Actor1Code", "Actor2Code", "ActionGeo_FeatureID",
        "GoldsteinScale", "NumMentions", "AvgTone", "SOURCEURL",
    )
    fact_cols = fact.columns
    io.merge(
        source_df=fact,
        target_path=f"{gold_base_path}/fact_events",
        merge_condition="target.GlobalEventID = source.GlobalEventID",
        update_set={c: f"source.{c}" for c in fact_cols},
        insert_set={c: f"source.{c}" for c in fact_cols},
    )

    for t in (f"{gold_base_path}/dim_actor", f"{gold_base_path}/dim_geography", f"{gold_base_path}/fact_events"):
        try:
            io.optimize(t)
        except Exception as e:
            logger.warning("optimize %s failed: %s", t, e)

    logger.info("--- Gold Built ---")


def _merge_dim(io: DeltaIOManager, df, target_path: str, key: str, update_cols: list[str] | None = None) -> None:
    if update_cols is None:
        update_cols = [c for c in df.columns if c != key]
    all_cols = df.columns
    io.merge(
        source_df=df,
        target_path=target_path,
        merge_condition=f"target.{key} = source.{key}",
        update_set={c: f"source.{c}" for c in update_cols},
        insert_set={c: f"source.{c}" for c in all_cols},
    )
