from pyspark.sql.functions import coalesce, col, lower, trim

c = spark.read.parquet(customers_silver) \
    .withColumn("email_norm", lower(trim(col("email")))) \
    .alias("c")

p = spark.read.parquet(profiles_silver) \
    .withColumn("email_norm", lower(trim(col("email")))) \
    .alias("p")

joined = c.join(p, on="email_norm", how="left")

enriched = (
    joined
    .withColumn("first_name", coalesce(col("c.first_name"), col("p.first_name")))
    .withColumn("last_name",  coalesce(col("c.last_name"),  col("p.last_name")))
    .withColumn("state",      coalesce(col("c.state"),      col("p.state")))
)

final_df = enriched.select(
    col("c.client_id").alias("client_id"),
    col("first_name"),
    col("last_name"),
    col("c.email").alias("email"),
    col("c.registration_date").alias("registration_date"),
    col("state"),
    col("p.birth_date").alias("birth_date"),
    col("p.phone_number").alias("phone_number"),
)
