from pyspark.sql import DataFrame
from pyspark.sql.functions import col, size, split, lit

def check_column_count(df: DataFrame, expected_count: int, delimiter: str = '\t') -> DataFrame:
    """
    Adds a 'n_fields' column to the DataFrame assuming input is a single 'value' column or similar text.
    Actually this logic is part of raw-to-silver.
    If we are dealing with a DataFrame that is already parsed but might have bad rows, we check against schema.
    
    But usually we read CSV with PERMISSIVE, so bad rows are tricky.
    
    Strategy: 
    Read as text -> check split count -> filter bad -> parse good.
    """
    return df.withColumn("n_fields", size(split(col("value"), delimiter)))

def validate_mandatory_fields(df: DataFrame, mandatory_cols: list) -> DataFrame:
    # Filter rows where mandatory columns are null
    cond = lit(True)
    for c in mandatory_cols:
        cond = cond & col(c).isNotNull()
    return df.filter(cond)
