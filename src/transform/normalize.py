from pyspark.sql.functions import trim, lower, col
def normalize(df):
    return (df.withColumn("operador", trim(lower(col("operador"))))
              .withColumn("turno", trim(lower(col("turno"))))
              .withColumn("cliente_id", trim(col("cliente_id"))))
