import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import lit, input_file_name
from pyspark.sql.types import StructType, StructField, StringType
from _utils import list_date_dirs, load_checkpoint, save_checkpoint, ensure_dir

def main(raw: str, bronze: str, checkpoint: str):
    spark = SparkSession.builder.appName("sales_to_bronze").getOrCreate()

    schema = StructType([
        StructField("CustomerId", StringType(), True),
        StructField("PurchaseDate", StringType(), True),
        StructField("Product", StringType(), True),
        StructField("Price", StringType(), True),
    ])

    all_dates = list_date_dirs(raw)
    done = load_checkpoint(checkpoint)
    new_dates = [d for d in all_dates if d not in done]

    if not new_dates:
        print("No new sales dates to process.")
        spark.stop()
        return

    paths = [f"{raw}/{d}/*.csv" for d in new_dates]

    df = (
        spark.read
        .option("header", True)
        .schema(schema)
        .csv(paths)
        .withColumn("ingest_dt", lit(None).cast("string"))
        .withColumn("source_file", input_file_name())
    )

    # ingest_dt from folder name: simplest via reading per-date to tag properly
    # Re-read per-date to set ingest_dt correctly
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
    (final_df.write.mode("append").parquet(bronze))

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
