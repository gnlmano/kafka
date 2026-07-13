# Kafka Crypto Ticker Pipeline

A small project to practice Kafka end to end — pulling live crypto ticker data, streaming it through Kafka, and landing it in S3.

## What it does

1. A producer script polls the CoinPaprika API every 10 seconds and pulls all ~2000 tickers in one request.
2. Each ticker gets sent to Kafka as its own message (keyed by ticker id), instead of pushing the whole payload as one big blob.
3. A consumer reads from the topic, buffers messages in memory, and flushes them to S3 in batches (by count or time, whichever comes first) instead of writing one file per message.

## Why it's built this way

- One message per ticker instead of one giant payload keeps things within Kafka's message size limits and lets consumers process records independently.
- Batching before writing to S3 avoids the small files problem — S3 is slow and costly with thousands of tiny objects.
- Keying by ticker id means all updates for the same coin land on the same partition, so ordering per coin is preserved.

## Current setup

- Single local broker, single partition, single consumer — enough to prove the pipeline works end to end.
- Data lands in S3 as newline-delimited JSON.

## Next steps

- Switch S3 output from JSON to partitioned Parquet (by date/hour) so it's actually queryable at scale.
- Register the S3 data as a table via Glue + Athena so it can be queried with SQL.
- Connect dbt on top of the Athena table for transformations.
- Add windowed aggregations (avg price per symbol per minute) using ksqlDB or Faust.
- Bump partition count and run multiple consumers in the same group to see parallel processing in action.
- Handle offsets properly — commit only after a successful S3 write, so a crash means replaying messages rather than losing them.