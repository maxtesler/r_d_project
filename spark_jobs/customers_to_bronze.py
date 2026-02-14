import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import lit, input_file_name
from pyspark.sql.types import StructType, StructField, StringType
from _utils import list_date_dirs, load_checkpoint, save_checkpoint, ensure_dir

def main(raw: str, bronze: str, checkpoint: str):
    spark = SparkSession.builder.appName("customers_to_bronze").getOrCreate()

    schema = StructType([
        StructField("Id", StringType(), True),
        StructField("FirstName", StringType(), True),
        StructField("LastName", StringType(), True),
        StructField("Email", StringType(), True),
        StructField("RegistrationDate", StringType(), True),
        StructField("State", StringType(), True),
    ])

    all_dates = list_date_dirs(raw)
    done = load_checkpoint(checkpoint)
    new_dates = [d for d in all_dates if d not in done]

    if not new_dates:
        print("No new customers dates to process.")
        spark.stop()
        return

    out_dfs = []
    for d in new_dates:
        ddf = (
            spark.read.option("header", True).schema(schema).csv(f"{raw}/{d}/*.csv")
            .withColumn("ingest_dt", lit(d))
            .withColumn("source_file", input_file_name())
        )
        out_dfs.append(ddf)

    final_df = out_dfs[0]
    for x in out_dfs[1:]:
        final_df = final_df.unionByName(x)

    ensure_dir(bronze)
    final_df.write.mode("append").parquet(bronze)

    done.update(new_dates)
    save_checkpoint(checkpoint, done)

    spark.stop()

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--raw", required=True)
    p.add_argument("--bronze", required=True)
    p.add_argument("--checkpoint", required=True)
    args = p.parse_args()
    main(args.raw, args.bronze, args.checkpoint)
