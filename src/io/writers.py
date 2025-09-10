def write_partitioned(df, path, partition_cols):
    (df.write.mode("overwrite").partitionBy(*partition_cols).parquet(path))
