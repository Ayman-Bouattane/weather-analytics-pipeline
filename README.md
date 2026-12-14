# Distributed Weather Analytics Pipeline

A batch pipeline that streams ten years of NOAA daily weather records through Kafka into a partitioned HDFS store, then analyses them with three chained MapReduce jobs on YARN.

**Data:** 1,381,656 daily records from 471 weather stations, 2015–2024 ([NOAA GSOD](https://www.ncei.noaa.gov/data/global-summary-of-the-day/access/)).

```
NOAA GSOD CSVs ──> GsodProducer ──> Kafka ──> GsodConsumer ──> HDFS
                                                               /noaagsod/region=*/year=*
                                                                        │
                                          ┌─────────────────────────────┤
                                          ▼                             ▼
                               Job 1: station-year stats     Job 2: seasonal trends
                                          │
                                          ▼
                               Job 3: yearly anomalies (|z| > 2)
```

## What each step does

| Step | Class | Output |
|---|---|---|
| Ingest | `GsodProducer` | Sends CSV rows to Kafka at a configurable rate |
| Store | `GsodConsumer` | Writes rows to HDFS, partitioned by region and year (70 partitions) |
| Job 1 | `Job1StationStats` | Mean, min and max temperature, precipitation and rainy days per station and year |
| Job 2 | `Job2SeasonalTrends` | Mean and standard deviation per region and season, with seasons flipped for the southern hemisphere |
| Job 3 | `Job3Anomalies` | Compares a target year with the region's other years and flags \|z\| > 2 |

## Design choices

- **Combiners that stay correct.** Means and standard deviations can't be averaged directly, so the custom Writables carry counts, sums and sums of squares. These can be merged in any order.
- **Custom partitioner.** In Job 2, `RegionPartitioner` sends every season of a region to the same reducer.
- **Job chaining.** Job 3 reads Job 1's small output instead of scanning the raw data again.

Effect of the combiner, measured on the full dataset:

| | Shuffle without combiner | Shuffle with combiner |
|---|---|---|
| Job 1 | 104.3 MB | 0.33 MB |
| Job 2 | 56.0 MB | 0.013 MB |

These figures come from Hadoop's local job runner with one input split per partition file. Job 2's results are identical with and without the combiner.

## Results: was 2024 unusual?

Temperatures are in °F, as published by NOAA. The baseline is 2015–2023.

| Region | 2024 mean | Baseline mean | z-score | |
|---|---|---|---|---|
| Africa | 78.49 | 77.53 | 4.16 | **anomaly** |
| Europe | 53.64 | 52.65 | 2.53 | **anomaly** |
| Other | 74.64 | 73.34 | 2.16 | **anomaly** |
| Asia | 72.87 | 72.34 | 1.37 | normal |
| N. America | 75.45 | 74.81 | 1.23 | normal |
| Oceania | 71.09 | 68.79 | 1.10 | normal |
| S. America | 72.29 | 72.40 | −0.13 | normal |

## Run it

Requires Java 11, Maven, Hadoop 3.3 and Kafka.

```bash
# 1. Get the data (into ~/gsod_data) and build
python3 scripts/download_gsod.py
mvn package

# 2. Kafka to HDFS
kafka-topics.sh --create --topic gsod-measurements --bootstrap-server localhost:9092 --partitions 4 --replication-factor 1
java -cp target/gsod-1.0.jar mr.GsodProducer ~/gsod_data gsod-measurements 5000
hadoop jar target/gsod-1.0.jar mr.GsodConsumer gsod-measurements

# 3. MapReduce jobs
hadoop jar target/gsod-1.0.jar mr.Job1StationStats   /noaagsod /out/job1
hadoop jar target/gsod-1.0.jar mr.Job2SeasonalTrends /noaagsod /out/job2
hadoop jar target/gsod-1.0.jar mr.Job3Anomalies      /out/job1 /out/job3 2024
```

Set `KAFKA_BOOTSTRAP` if the broker isn't on `localhost:9092`. Add `nocombiner` as a third argument to Job 1 or Job 2 to compare shuffle sizes.

## Limitations

- Regions are simple latitude/longitude boxes, not real continent borders. For example, the Middle East falls under Africa.
- Regional means weight every station-day equally and the set of reporting stations changes over time, so the anomalies describe this sample, not the regional climate.
- The baseline has only nine years, so z-scores are indicative.
- The consumer commits offsets automatically, so a crash could lose or duplicate rows.

*Big Data I project, Euromed University of Fez (EIDIA), 2026.*
