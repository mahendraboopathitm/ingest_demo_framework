# YouTube Community Connector

Ingests data from YouTube Data API (v3) into Databricks using Lakeflow Community Connectors.

## Configuration Requirements

1. **YouTube API Key**: Acquire a YouTube API Key from the Google Cloud Console.
2. **Databricks Secret Scope**:
   Create a secret scope for your customer (e.g., `customer_a_secrets`) and upload your API key:
   ```bash
   databricks secrets create-scope customer_a_secrets
   databricks secrets put-secret customer_a_secrets youtube_api_key --string-value "YOUR_YOUTUBE_API_KEY"
   ```

## Deployment Configuration

Add the YouTube connector configuration to your deployment file (`deployments/customer_a/deployment.yaml`):

```yaml
connectors:
  - name: "youtube"
    connection_name: "customer_a_youtube"
    credentials:
      api_key: "youtube_api_key"
    tables:
      - source_table: "video_stats"
        destination_table: "youtube_video_stats"
      - source_table: "channel_stats"
        destination_table: "youtube_channel_stats"
```
