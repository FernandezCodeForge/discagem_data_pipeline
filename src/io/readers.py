from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType
def build_schema(conf):
    t = {"string": StringType(), "integer": IntegerType(), "date": DateType()}
    return StructType([StructField(c["name"], t[c["type"]], c["nullable"]) for c in conf["schema"]])
def read_raw(spark, input_path, conf):
    opts = conf["ingestion"]["options"]
    df = (spark.read.option("header", str(opts.get("header", True)).lower())
                  .option("delimiter", opts.get("delimiter", ","))
                  .option("encoding", opts.get("encoding", "utf-8"))
                  .schema(build_schema(conf)).csv(input_path))
    for c in df.columns: df = df.withColumnRenamed(c, c.strip().lower())
    return df
