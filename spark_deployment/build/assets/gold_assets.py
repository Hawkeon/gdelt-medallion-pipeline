from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from ..io.delta_io import DeltaIOManager
import logging
import os

logger = logging.getLogger(__name__)

def build_star_schema(spark: SparkSession, silver_path: str, gold_base_path: str, min_batch_ts: int = 0):
    logger.info("--- Building Gold Layer Star Schema ---")
    logger.info(f"Processing Silver batches >= {min_batch_ts}")

    io = DeltaIOManager(spark)

    if not io.exists(silver_path):
        logger.warning("Silver table does not exist yet. Exiting.")
        return

    silver_df = io.read(silver_path)

    if min_batch_ts > 0:
        silver_df = silver_df.filter(col("batch_ts") >= min_batch_ts)
        logger.info(f"Filtered Silver to {silver_df.count()} rows for incremental build")

    # --- DIM ACTOR ---
    logger.info("Extracting Dim Actor...")
    actor1_df = silver_df.select(
        col("Actor1Code").alias("ActorCode"),
        col("Actor1Name").alias("ActorName"),
        col("Actor1CountryCode").alias("CountryCode"),
        col("Actor1Religion1Code").alias("ReligionCode"),
        col("Actor1Type1Code").alias("TypeCode")
    ).filter(col("ActorCode").isNotNull())
    
    actor2_df = silver_df.select(
        col("Actor2Code").alias("ActorCode"),
        col("Actor2Name").alias("ActorName"),
        col("Actor2CountryCode").alias("CountryCode"),
        col("Actor2Religion1Code").alias("ReligionCode"),
        col("Actor2Type1Code").alias("TypeCode")
    ).filter(col("ActorCode").isNotNull())
    
    dim_actor = actor1_df.union(actor2_df).distinct()
    # Deduplicate in case of minor variations
    dim_actor = dim_actor.dropDuplicates(["ActorCode"])
    
    target_dim_actor = f"{gold_base_path}/dim_actor"
    logger.info("Merging Dim Actor...")
    io.merge(
        source_df=dim_actor,
        target_path=target_dim_actor,
        merge_condition="target.ActorCode = source.ActorCode",
        update_set={"ActorName": "source.ActorName", "CountryCode": "source.CountryCode", "ReligionCode": "source.ReligionCode", "TypeCode": "source.TypeCode"},
        insert_set={"ActorCode": "source.ActorCode", "ActorName": "source.ActorName", "CountryCode": "source.CountryCode", "ReligionCode": "source.ReligionCode", "TypeCode": "source.TypeCode"}
    )
    
    # --- DIM GEOGRAPHY ---
    logger.info("Extracting Dim Geography...")
    geo_action = silver_df.select(
        col("ActionGeo_FeatureID").alias("Geo_FeatureID"),
        col("ActionGeo_Type").alias("Geo_Type"),
        col("ActionGeo_FullName").alias("Geo_FullName"),
        col("ActionGeo_CountryCode").alias("Geo_CountryCode"),
        col("ActionGeo_Lat").alias("Geo_Lat"),
        col("ActionGeo_Long").alias("Geo_Long")
    ).filter(col("Geo_FeatureID").isNotNull())
    
    geo_actor1 = silver_df.select(
        col("Actor1Geo_FeatureID").alias("Geo_FeatureID"),
        col("Actor1Geo_Type").alias("Geo_Type"),
        col("Actor1Geo_FullName").alias("Geo_FullName"),
        col("Actor1Geo_CountryCode").alias("Geo_CountryCode"),
        col("Actor1Geo_Lat").alias("Geo_Lat"),
        col("Actor1Geo_Long").alias("Geo_Long")
    ).filter(col("Geo_FeatureID").isNotNull())

    geo_actor2 = silver_df.select(
        col("Actor2Geo_FeatureID").alias("Geo_FeatureID"),
        col("Actor2Geo_Type").alias("Geo_Type"),
        col("Actor2Geo_FullName").alias("Geo_FullName"),
        col("Actor2Geo_CountryCode").alias("Geo_CountryCode"),
        col("Actor2Geo_Lat").alias("Geo_Lat"),
        col("Actor2Geo_Long").alias("Geo_Long")
    ).filter(col("Geo_FeatureID").isNotNull())
    
    dim_geo = geo_action.union(geo_actor1).union(geo_actor2).distinct()
    # Deduplicate by Geo_FeatureID in case of minor variations
    dim_geo = dim_geo.dropDuplicates(["Geo_FeatureID"])

    target_dim_geo = f"{gold_base_path}/dim_geography"
    logger.info("Merging Dim Geography...")
    io.merge(
        source_df=dim_geo,
        target_path=target_dim_geo,
        merge_condition="target.Geo_FeatureID = source.Geo_FeatureID",
        update_set={"Geo_Type": "source.Geo_Type", "Geo_FullName": "source.Geo_FullName", "Geo_CountryCode": "source.Geo_CountryCode", "Geo_Lat": "source.Geo_Lat", "Geo_Long": "source.Geo_Long"},
        insert_set={"Geo_FeatureID": "source.Geo_FeatureID", "Geo_Type": "source.Geo_Type", "Geo_FullName": "source.Geo_FullName", "Geo_CountryCode": "source.Geo_CountryCode", "Geo_Lat": "source.Geo_Lat", "Geo_Long": "source.Geo_Long"}
    )
    
    # --- FACT EVENTS ---
    logger.info("Extracting Fact Events...")
    fact_events = silver_df.select(
        col("GlobalEventID"),
        col("event_date"),
        col("EventCode"),
        col("Actor1Code"),
        col("Actor2Code"),
        col("ActionGeo_FeatureID"),
        col("GoldsteinScale"),
        col("NumMentions"),
        col("AvgTone"),
        col("SOURCEURL")
    )
    
    target_fact_events = f"{gold_base_path}/fact_events"
    logger.info("Merging Fact Events...")
    fact_cols = fact_events.columns
    io.merge(
        source_df=fact_events,
        target_path=target_fact_events,
        merge_condition="target.GlobalEventID = source.GlobalEventID",
        update_set={c: f"source.{c}" for c in fact_cols},
        insert_set={c: f"source.{c}" for c in fact_cols}
    )
    
    # --- OPTIMIZE ---
    logger.info("--- Running Delta Optimize on Gold Tables ---")
    try:
        logger.info("Optimizing Dim Actor...")
        io.optimize(target_dim_actor)
        logger.info("Optimizing Dim Geography...")
        io.optimize(target_dim_geo)
        logger.info("Optimizing Fact Events...")
        io.optimize(target_fact_events)
    except Exception as e:
        logger.warning(f"Gold Optimization failed: {e}")

    logger.info("--- Gold Layer Built Successfully ---")
