# Road Accident Severity: Spark ML Model + Real-Time Kafka Streaming Pipeline

An end-to-end big data project in two parts. **Part A** trains a Spark ML model that predicts the severity (1-10) of UK road accidents from information available at dispatch time. **Part B** serves that model on a live stream: a Kafka producer simulates incoming accident reports, Spark Structured Streaming scores them in real time, and a Kafka consumer renders a live dashboard.

Built for Monash FIT5202 (Big Data Processing), Assignments 2A and 2B.

```
streaming_collision.csv        GBT PipelineModel (from Part A)
        |                                |
        v                                v
 [Task 1] Kafka producer --> topic: road_accidents --> [Task 2] Spark Structured Streaming
  (50-100 records/sec)                                   |  join static vehicle/casualty data
                                                         |  feature engineering + GBT inference
                                                         |  watermark (30 s) + tumbling windows
                                                         v
                                                  Parquet (streaming sink)
                                                         |
                                                         v
                                   topics: high_severity_stream
                                           severity_counts_stream
                                           district_severity_stream
                                                         |
                                                         v
                                          [Task 3] Kafka consumer + live dashboard
```

## Part A: Model training (`A2A_vkan0013.ipynb`)

**Data:** four linked tables joined on `collision_index`.

| Table | Rows | Grain |
|---|---|---|
| collision | 9,015,100 | one per crash (road, weather, light, speed limit, area, date/time) |
| vehicle | 16,099,146 | one per vehicle |
| casualty (`a2_accidents`) | 11,974,250 | one per casualty |
| severity rating | 9,015,100 | label, 1-10 |

**Pipeline**
1. **Load** with explicit schemas (typed from the metadata sheet) into a SparkSession configured through `SparkConf` (local, 32 MB max partition size).
2. **Aggregate** vehicle and casualty tables to one row per collision, then left-join onto the collision table: 9,015,100 rows in the flat table.
3. **Clean and impute:** `-1` / `99` sentinel codes become nulls; `road_surface_conditions` imputed with the mode per weather group; `avg_driver_age` cleaned to a 16-100 range and mean-imputed with the MLlib `Imputer`; unusable columns (lat/long, vehicle age) dropped.
4. **Engineered features** (both justified with EDA plots):
   - `PeakTraffic`: Peak (07-09 and 16-18) vs OffPeak, from the hourly accident distribution.
   - `SpeedRisk`: Low / Medium / High from speed limit crossed with hazardous road surface.
5. **Spark ML pipeline:** 16 `StringIndexer`s, then `OneHotEncoder`, then `VectorAssembler`, then a regressor (19 stages in total).
6. **Models:** Random Forest and Gradient-Boosted Trees, both as **regressors**, because severity is ordinal and a miss by 5 should cost more than a miss by 1. 70/30 split with seed 2026 (6,313,672 train / 2,701,428 test).
7. **Tuning:** `ParamGridBuilder` over `maxDepth` [7, 9] and `stepSize` [0.1, 0.05] with `TrainValidationSplit` (80/20). `TrainValidationSplit` instead of `CrossValidator` because 3-fold CV would mean 3x the model fits on 6M+ rows locally.

**Results (test set)**

| Model | RMSE | MAE | R² |
|---|---|---|---|
| Random Forest (50 trees, depth 10) | 0.7460 | 0.5581 | 0.4904 |
| GBT baseline (30 iters, depth 7) | 0.7388 | 0.5522 | 0.5002 |
| **GBT tuned (depth 9, step 0.1)** | **0.7325** | **0.5451** | **0.5087** |

The tuned GBT is saved as a `PipelineModel` and loaded in Part B. Gains from tuning are small but consistent across all three metrics. Roughly half the variance in severity is left unexplained, which is plausible for accident data that lacks driver behaviour (fatigue, distraction, etc.).

## Part B: Real-time streaming

### Task 1: Producer (`Assignment-2B-Task1_producer_vkan0013.ipynb`)
- Loads `streaming_collision.csv` (32,771 records, calendar year 2025) and sorts it chronologically.
- Every second, reads a random **50-100 records** from a moving pointer, stamps each with `accident_ts` (Unix seconds), and publishes the batch as one JSON message to the Kafka topic `road_accidents`. The pointer wraps around at the end of the file.
- Plain Python (`kafka-python`), no Spark, to mimic a low-power sensor.

### Task 2: Spark Structured Streaming (`Assignment-2B-Task2_spark_streaming_vkan0013.ipynb`)
- SparkSession: 4 cores, `Europe/London` timezone, checkpoint location set.
- Reads the Kafka topic, parses the JSON array, explodes it to one row per record, and casts string fields to proper types.
- **Watermark** of 30 s on `accident_ts` (as event time).
- Re-creates the Part A feature logic (sentinel cleanup, `PeakTraffic`, `SpeedRisk`), then joins **cached static lookups** (vehicle and casualty aggregates) onto each micro-batch.
- Loads the saved GBT `PipelineModel` and runs `.transform()` on the stream.
- Three windowed aggregations on the predictions:

  | Query | Window | Output |
  |---|---|---|
  | 6a | 5 s | count of high-severity accidents (prediction >= 7) |
  | 6b | 10 s | accident count per severity bucket (1-10) |
  | 6c | 30 s | low (1-3) / medium (4-6) / high (7-10) counts per police-force area |

- Each aggregation is printed to the console and written to **streaming Parquet**. The Parquet folders are then read back as streams and published to three Kafka topics: `high_severity_stream`, `severity_counts_stream`, `district_severity_stream`.

### Task 3: Consumer and dashboard (`Assignment-2B-Task3_consumer_vkan0013.ipynb`)
One Kafka consumer per output topic, feeding a single live matplotlib dashboard with three plots:
- **Line chart:** high-severity accidents per 5 s window (rolling last 40 windows).
- **Histogram:** cumulative accidents by severity bucket.
- **Bubble map:** accident volume per police-force area on a UK map, using approximate district centroids.

## Tech stack

PySpark 4.1.1 (DataFrames, MLlib, Structured Streaming), Apache Kafka, Parquet, kafka-python, pandas, matplotlib, seaborn, Docker, Jupyter

## Running it

The notebooks were written for the unit's **Docker environment**, where a Kafka broker is reachable at `kafka:9092` and Spark runs locally. The datasets are course-provided and not included in this repo.

**Dependencies** (if your environment doesn't already have them)
```bash
pip install pyspark==4.1.1 kafka-python pandas openpyxl matplotlib seaborn numpy
```
Task 2 pulls the Kafka connector at startup via `spark-sql-kafka-0-10_2.13:4.1.1` (Scala 2.13 build, matching Spark 4.1.1), so it needs internet access on first run.

**Data files expected next to the notebooks**
- Part A: `a2_collision.csv`, `a2_vehicle.csv`, `a2_accidents.csv`, `severity_rating.csv`, `a2_metadata.xlsx`
- Part B: `streaming_collision.csv`, `vehicle.csv`, `a2_accidents.csv`

**Order of execution**
1. Run `A2A_vkan0013.ipynb` end to end. It saves the tuned model to `/tmp/GBT_tuned_model` (note: `/tmp` is wiped if the container is rebuilt).
2. Make sure the Kafka broker is up.
3. Run **Task 2** first. It subscribes with `startingOffsets="latest"`, so it must be running before data is produced.
4. Run **Task 1** to start the producer (it loops until you stop the kernel).
5. Run **Task 3** to open the live dashboard (needs the interactive `%matplotlib notebook` backend).

Stop the streaming queries and the producer by interrupting their kernels.

## Notes and limitations
- Model quality is modest (R² ~0.51). The project focus is the pipeline, not squeezing the last bit of accuracy.
- Local-mode resource limits shaped several choices: a 4-combination tuning grid, `TrainValidationSplit` over cross-validation, and `F.first()` instead of a true mode for the primary vehicle type/manoeuvre.
- District bubble positions on the map are approximate force-area centroids, not exact boundaries.
- Timestamps are simulated: `accident_ts` is the time the producer sent the record, not the recorded accident time.

## Author

Venkat Nitin Kanduri ([LinkedIn](https://linkedin.com/in/kanduri-venkat-nitin-062810205) | [GitHub](https://github.com/NitinKanduri))
