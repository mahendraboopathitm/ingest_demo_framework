import dlt
from pyspark.sql.functions import col, current_timestamp

# This is a Databricks Delta Live Tables (SDP) Python module for the Silver layer.
# It reads from the Bronze tables (ingested by community connectors) and applies cleansing.

@dlt.table(
    name="silver_youtube_video_stats_cleaned",
    comment="Cleaned and deduplicated YouTube video statistics."
)
@dlt.expect_or_drop("valid_video_id", "video_id IS NOT NULL")
def silver_youtube_video_stats_cleaned():
    # In a real scenario, the source table name would match the bronze table created by the connector
    return (
        dlt.read("youtube_video_stats_bronze")
        .dropDuplicates(["video_id", "date"])
        .withColumn("processed_at", current_timestamp())
    )

@dlt.table(
    name="silver_google_ads_performance_cleaned",
    comment="Cleaned Google Ads performance metrics."
)
@dlt.expect_or_drop("valid_campaign", "campaign_id IS NOT NULL")
def silver_google_ads_performance_cleaned():
    return (
        dlt.read("google_ads_performance_bronze")
        .dropDuplicates(["campaign_id", "date"])
        .withColumn("processed_at", current_timestamp())
    )
