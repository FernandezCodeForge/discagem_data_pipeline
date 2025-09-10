from pyspark.sql.functions import sum as _sum, countDistinct
def gold_aggregations(df):
    return (df.groupBy("data_ligacao","operador","turno")
              .agg(_sum("tentativas").alias("tentativas_total"),
                   countDistinct("cliente_id").alias("clientes_distintos")))
