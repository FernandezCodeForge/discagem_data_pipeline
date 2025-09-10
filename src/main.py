import argparse, yaml
from pyspark.sql import SparkSession
from src.common.logging_conf import get_logger
from src.io.readers import read_raw
from src.io.writers import write_partitioned
from src.quality.checks import enforce_not_null, enforce_non_negative, enforce_allowed_values, enforce_unique_combination
from src.transform.normalize import normalize
from src.transform.aggregations import gold_aggregations

lg = get_logger("discagem.pipeline")
def spark_session(app_name): 
    return (SparkSession.builder.appName(app_name)
            .config("spark.sql.session.timeZone","UTC")
            .config("spark.sql.shuffle.partitions","4").getOrCreate())
def load_conf():
    with open("conf/config.yaml","r",encoding="utf-8") as f: return yaml.safe_load(f)
def run(run_date=None):
    conf = load_conf(); spark = spark_session(conf["app"]["name"])
    df = read_raw(spark, "data/raw", conf)
    df_bronze = normalize(df)
    q = conf["quality"]
    df_checked = enforce_not_null(df_bronze, q["not_null"], q["max_null_ratio_pct"])
    df_checked = enforce_non_negative(df_checked, q["non_negative"])
    df_checked = enforce_allowed_values(df_checked, "turno", q["allowed_turnos"])
    df_checked = enforce_unique_combination(df_checked, q["unique_combination"])
    write_partitioned(df_checked, conf["app"]["silver_path"], ["data_ligacao"])
    df_gold = gold_aggregations(df_checked)
    write_partitioned(df_gold, conf["app"]["gold_path"], ["data_ligacao"])
    lg.info("Pipeline concluído."); spark.stop()
if __name__=="__main__":
    p=argparse.ArgumentParser(); p.add_argument("--run-date", required=False); a=p.parse_args(); run(a.run_date)
