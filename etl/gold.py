import dlt
from pyspark.sql.functions import sum, avg, col

# This is a Databricks Delta Live Tables (SDP) Python module for the Gold layer.
# It reads from the Silver tables and generates business-level aggregations.

@dlt.table(
    name="gold_daily_channel_performance",
    comment="Daily aggregated YouTube channel performance metrics (Views, Likes, Comments)."
)
def gold_daily_channel_performance():
    return (
        dlt.read("silver_youtube_video_stats_cleaned")
        .groupBy("channel_id", "date")
        .agg(
            sum("views").alias("total_views"),
            sum("likes").alias("total_likes"),
            sum("comments").alias("total_comments")
        )
    )

@dlt.table(
    name="gold_campaign_roi_summary",
    comment="Summary of Campaign ROI combining Google Ads cost and conversions."
)
def gold_campaign_roi_summary():
    return (
        dlt.read("silver_google_ads_performance_cleaned")
        .groupBy("campaign_id", "campaign_name")
        .agg(
            sum("cost").alias("total_spend"),
            sum("conversions").alias("total_conversions"),
            (sum("conversions") / sum("cost")).alias("conversion_rate_per_spend")
        )
    )
