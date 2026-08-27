from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, LongType, DoubleType
)

GDELT_EVENTS_V2_SCHEMA = StructType([
    StructField("GlobalEventID", LongType(), True), # 0
    StructField("Day", IntegerType(), True),           # 1 YYYYMMDD
    StructField("MonthYear", IntegerType(), True),     # 2 YYYYMM
    StructField("Year", IntegerType(), True),          # 3
    StructField("FractionDate", DoubleType(), True),   # 4

    # Actor 1
    StructField("Actor1Code", StringType(), True),     # 5
    StructField("Actor1Name", StringType(), True),     # 6
    StructField("Actor1CountryCode", StringType(), True), # 7
    StructField("Actor1KnownGroupCode", StringType(), True), # 8
    StructField("Actor1EthnicCode", StringType(), True), # 9
    StructField("Actor1Religion1Code", StringType(), True), # 10
    StructField("Actor1Religion2Code", StringType(), True), # 11
    StructField("Actor1Type1Code", StringType(), True), # 12
    StructField("Actor1Type2Code", StringType(), True), # 13
    StructField("Actor1Type3Code", StringType(), True), # 14

    # Actor 2
    StructField("Actor2Code", StringType(), True),      # 15
    StructField("Actor2Name", StringType(), True),      # 16
    StructField("Actor2CountryCode", StringType(), True), # 17
    StructField("Actor2KnownGroupCode", StringType(), True), # 18
    StructField("Actor2EthnicCode", StringType(), True), # 19
    StructField("Actor2Religion1Code", StringType(), True), # 20
    StructField("Actor2Religion2Code", StringType(), True), # 21
    StructField("Actor2Type1Code", StringType(), True), # 22
    StructField("Actor2Type2Code", StringType(), True), # 23
    StructField("Actor2Type3Code", StringType(), True), # 24

    # Event codes + metrics
    StructField("IsRootEvent", IntegerType(), True),     # 25
    StructField("EventCode", StringType(), True),        # 26
    StructField("EventBaseCode", StringType(), True),    # 27
    StructField("EventRootCode", StringType(), True),    # 28
    StructField("QuadClass", IntegerType(), True),       # 29
    StructField("GoldsteinScale", DoubleType(), True),   # 30
    StructField("NumMentions", IntegerType(), True),     # 31
    StructField("NumSources", IntegerType(), True),      # 32
    StructField("NumArticles", IntegerType(), True),     # 33
    StructField("AvgTone", DoubleType(), True),          # 34

    # Actor1 Geo
    StructField("Actor1Geo_Type", IntegerType(), True),      # 35
    StructField("Actor1Geo_FullName", StringType(), True),   # 36
    StructField("Actor1Geo_CountryCode", StringType(), True), # 37
    StructField("Actor1Geo_ADM1Code", StringType(), True),   # 38
    StructField("Actor1Geo_ADM2Code", StringType(), True),   # 39
    StructField("Actor1Geo_Lat", StringType(), True),        # 40 - Using String to avoid parsing errors initially
    StructField("Actor1Geo_Long", StringType(), True),       # 41 - Using String
    StructField("Actor1Geo_FeatureID", StringType(), True),  # 42

    # Actor2 Geo
    StructField("Actor2Geo_Type", IntegerType(), True),      # 43
    StructField("Actor2Geo_FullName", StringType(), True),   # 44
    StructField("Actor2Geo_CountryCode", StringType(), True), # 45
    StructField("Actor2Geo_ADM1Code", StringType(), True),   # 46
    StructField("Actor2Geo_ADM2Code", StringType(), True),   # 47
    StructField("Actor2Geo_Lat", StringType(), True),        # 48 - Using String
    StructField("Actor2Geo_Long", StringType(), True),       # 49 - Using String
    StructField("Actor2Geo_FeatureID", StringType(), True),  # 50

    # Action Geo
    StructField("ActionGeo_Type", IntegerType(), True),      # 51
    StructField("ActionGeo_FullName", StringType(), True),   # 52
    StructField("ActionGeo_CountryCode", StringType(), True), # 53
    StructField("ActionGeo_ADM1Code", StringType(), True),   # 54
    StructField("ActionGeo_ADM2Code", StringType(), True),   # 55
    StructField("ActionGeo_Lat", StringType(), True),        # 56 - Using String
    StructField("ActionGeo_Long", StringType(), True),       # 57 - Using String
    StructField("ActionGeo_FeatureID", StringType(), True),  # 58

    # Provenance
    StructField("DATEADDED", LongType(), True),      # 59 YYYYMMDDHHMMSS - kept as Long for now
    StructField("SOURCEURL", StringType(), True),    # 60
])
# Note: Actual TSV has 58 columns? Let's check. 
# Documentation says GDELT 2.0 Event CSV format has 61 columns?
# Actually it depends on the version. 
# GDELT 2.0 doc: http://data.gdeltproject.org/documentation/GDELT-Event_Codebook-V2.0.pdf
#  GlobalEventID (1) .. SOURCEURL (61)
# My list above has 61 fields (indices 0 to 60). 
