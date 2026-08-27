from pyspark.sql import SparkSession, DataFrame
from delta.tables import DeltaTable
from typing import Any, Optional, List
from .base import IOManager

class DeltaIOManager(IOManager):
    def __init__(self, spark: SparkSession):
        self.spark = spark

    def read(self, path: str, **kwargs) -> DataFrame:
        return self.spark.read.format("delta").load(path)

    def write(self, data: DataFrame, path: str, mode="overwrite", partition_by: Optional[List[str]] = None, **kwargs) -> None:
        writer = data.write.format("delta").mode(mode)
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.save(path)

    def exists(self, path: str) -> bool:
        return DeltaTable.isDeltaTable(self.spark, path)

    def merge(self, 
              source_df: DataFrame, 
              target_path: str, 
              merge_condition: str, 
              update_set: dict = None,
              insert_set: dict = None):
        
        if not self.exists(target_path):
             # Initial load
             self.write(source_df, target_path, mode="overwrite") # Assuming partition_by handled in write kwargs or caller
             return

        delta_table = DeltaTable.forPath(self.spark, target_path)
        
        builder = delta_table.alias("target").merge(
            source_df.alias("source"),
            merge_condition
        )
        
        if update_set:
            builder = builder.whenMatchedUpdate(set=update_set)
        else:
            builder = builder.whenMatchedUpdateAll()
            
        if insert_set:
            builder = builder.whenNotMatchedInsert(values=insert_set)
        else:
             builder = builder.whenNotMatchedInsertAll()
             
        builder.execute()

    def optimize(self, path: str):
        if self.exists(path):
            delta_table = DeltaTable.forPath(self.spark, path)
            delta_table.optimize().executeCompaction()

    def vacuum(self, path: str, retention_hours: float = 168):
        if self.exists(path):
            delta_table = DeltaTable.forPath(self.spark, path)
            delta_table.vacuum(retention_hours)
