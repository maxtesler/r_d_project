import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower, trim, regexp_replace, to_date
from _utils import load_checkpoint, save_checkpoint, ensure_dir

def main(bronze: str, silver: str, checkpoint: str):
    spark = SparkSession.builder.appName("sales_to_silver").getOrCreate()

    df = spark.read.parquet(bronze)

    # process only new ingest_dt
    done = load_checkpoint(checkpoint)
    ingest_dates = [r["ingest_dt"] for r in df.select("ingest_dt").distinct().collect() if r["ingest_dt"]]
    new_dates = [d for d in ingest_dates if d not in done]

    if not new_dates:
        print("No new bronze sales partitions to move to silver.")
        spark.stop()
        return

    fdf = df.filter(col("ingest_dt").isin(new_dates))

    # Clean & type
    cleaned = (
        fdf
        .withColumn("client_id", trim(col("CustomerId")))
        .withColumn("purchase_date", to_date(trim(col("PurchaseDate")), "yyyy-M-d"))
        .withColumn("product_name", trim(col("Product")))
        .withColumn("price_raw", trim(col("Price")))
    )

    # Price cleaning: remove currency signs, spaces, convert commas to dots, keep digits/dot only
    cleaned = (
        cleaned
        .withColumn("price_norm", regexp_replace(col("price_raw"), r"[$€₴]", ""))
        .withColumn("price_norm", regexp_replace(col("price_norm"), r"\s+", ""))
        .withColumn("price_norm", regexp_replace(col("price_norm"), ",", "."))
        .withColumn("price_norm", regexp_replace(col("price_norm"), r"[^0-9.]", ""))
        .withColumn("price", col("price_norm").cast("double"))
    )

    # Basic filters (optional but sane)
    cleaned = cleaned.filter(col("client_id").isNotNull() & (col("client_id") != ""))
    cleaned = cleaned.filter(col("purchase_date").isNotNull())
    cleaned = cleaned.filter(col("price").isNotNull())

    silver_df = cleaned.select(
        col("client_id"),
        col("purchase_date"),
        col("product_name"),
        col("price"),
    )

    ensure_dir(silver)
    (silver_df.write.mode("append").partitionBy("purchase_date").parquet(silver))

    done.update(new_dates)
    save_checkpoint(checkpoint, done)

    spark.stop()

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--bronze", required=True)
    p.add_argument("--silver", required=True)
    p.add_argument("--checkpoint", required=True)
    args = p.parse_args()
    main(args.bronze, args.silver, args.checkpoint)
