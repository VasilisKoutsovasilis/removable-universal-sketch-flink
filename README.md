# **Removable Universal Sketch - Flink/Kafka Pipeline**

A Java implementation of the Removable Universal Sketch (RUS) integrated with an Apache Flink streaming job and Apache Kafka. The project explores online estimation of per-element frequencies, heavy hitters, and frequency moments over a turnstile stream with bounded deletions.

The sketch implementation is based on the algorithm descriptions and pseudocode in the paper cited below. The Flink layer distributes stream processing across parallel subtasks, broadcasts requests, combines partial estimates, and publishes results to Kafka.

## **Research Reference**

Liang Zheng, Qingjun Xiao, and Xuyuan Cai. “A Universal Sketch for Estimating Heavy Hitters and Per-Element Frequency Moments in Data Streams with Bounded Deletions.” Proceedings of the ACM on Management of Data, 2(6), Article 224, December 2024. https://doi.org/10.1145/3698799

This repository is an independent implementation/project adaptation; it is not an official implementation from the paper's authors.

## **Associated Diploma Thesis**

This implementation was developed as part of the diploma thesis “Implementation of a Universal Sketch for Heavy Hitters and Frequency Moments in Apache Flink” at the Technical University of Crete. The full thesis is available through the university repository: View the thesis (DOI: https://doi.org/10.26233/heallink.tuc.105904).

## **Main Capabilities**

- Maintains a layered RUS structure for online universal stream measurements on high-speed and volume streams.
- Tracks candidate heavy hitters using per-layer error bounded pre-filters and single update Count sketches using Removable Active Counters.
- Supports simultaneous computation of per-element frequency, heavy hitter and moment estimation queries.
- Supports dynamic creation of a RUS instance at runtime.
- Supports merging compatible RUS instances, including their per-layer structures and moment-estimator state.
- Connects data and request streams from Kafka to a parallel Flink job and writes the computed estimations to Kafka.
- Supports custom partial estimate merge semantics not addressed in the original paper.

## **Architecture**

![alt text](image.png)

### **Processing Flow**
1. The data consumer reads JSON records from the data topic and deserializes them into `messages.Datapoint` objects (`key`, `freq`). The data source is configured to start from the earliest Kafka offset.
2. The request consumer reads JSON records from the request topic and deserializes them into `messages.Request` objects. The request source is configured to start from the latest offset, so requests published before the job starts are not replayed by this consumer.
3. Flink keys the data stream by `Datapoint.key`. Request messages are broadcast to the parallel synopsis-maintenance operators in order for all the synopses instances to process the user requests.
4. Each synopsis-maintenance operator maintains a local `RUS_Synopsis`. Incoming datapoints update the synopsis; query requests produce partial estimates or create/delete the rus synopsis.
5. EstimateReduce groups partial results by `qUID`. It sums partial per-element or moment estimates, or combines partial heavy-hitter candidate maps and applies the aggregate threshold. The `qUID` field is used so that every concurrent query maintains its own independent instance of state, preventing interference between overlapping queries.
6. The resulting `Estimation` is serialized as JSON and sent to the configured Kafka output topic. The Kafka record key is the request ID.

## **Sketch Implementation**

The main implementation is under `src/main/java/UniversalSketch`:
- `RUS` manages the hierarchy of sampling layers, routes keys to layers using a hash-based rule, updates the layers, computes estimates, and merges compatible RUS instances.
- `RAS` is the per-layer structure. It combines a `KP-CF` prefilter with an `RA_SuCS` approximate counter sketch.
- `Prefilter` maintains candidate heavy hitters utilizing the Cuckoo Filter along Kicking Path (KP-CF) algorithm and a tiny histogram providing the minimum global frequency estimation.
- `RA_SuCS` is a single update modification of the traditional Count Sketch algorithm that utilizes optimally the Removable Active Counters (`RAC`s) to provide per-element frequency estimations.
- `RAC` implements compact signed approximate counters using a 16-bit representation and stochastic rounding.
- `MomentEstimator` maintains online estimates for the supported universal statistics.

## **Technology Stack**

| Component | Version/Implementation |
|-----------|------------------------|
| Language  | Java 8                 |
| Build     | Maven                  |
| Stream Processing | Apache Flink 1.9.3 | 
| Messaging | Apache Kafka, through Flink's Kafka connector for Flink 1.9.3|
| Serialization | Jackson Databind |
| Hashing | Apache Commons Codec  (MurmurHash3)

## **Build**

Requirements

- JDK 8
- Maven
- A Kafka cluster with the input and output topics created
- A Flink cluster, or a local Flink environment suitable for running the job

The intended build command is:
```
mvn clean package
```

## **Run**

The job accepts **seven positional arguments**, in this order:
1. `data-topic` — Kafka topic containing datapoints
2. `request-topic` — Kafka topic containing query/control requests
3. `output-topic` — Kafka topic for estimations
4. `bootstrap-servers` — comma-separated Kafka broker list (host:port,host:port)
5. `parallelism` — Flink job parallelism
6. `data-consumer-group` — consumer group for the data topic
7. `request-consumer-group` — consumer group for the request topic

Example, (replace the placeholders with your Kafka/Flink environment):
```
flink run \
  -c Flink193Thesis.StreamingJob \
  target/Flink193Thesis-1.0-SNAPSHOT.jar \
  <data-topic> \
  <request-topic> \
  <output-topic> \
  <broker-1:1234,broker-2:5678> \
  <parallelism> \
  <data-consumer-group> \
  <request-consumer-group>
```

The `parallelism` supplied to the job should match the `parallelism` field in query requests; the reducer uses that field to determine how many partial results to collect.

> **Configuration note**: `SynopsesMaintenance.open()` currently creates a synopsis using hard-coded parameters (`768`, `true`, `2731`, `12`, `true`, `42`). In `RUS_Synopsis`, the first two values represent the memory amount and whether that amount is in KB (`true`) or MB (`false`); the remaining values configure `k`, layer count, online moment estimation, and the seed. Change the source configuration or use the request lifecycle below when a different configuration is required.

## **Kafka Message Formats**

### **Data records**
`Datapoint` is a JSON object with a string key and an integer update/frequency weight:

```
{
    "key": "item-32",
    "freq": 1
}
```

The implementation accepts signed integer weights at the sketch-update boundary; a negative weight represents a decrement. The stream model described by the reference paper assumes bounded deletions.

### **Requests**

A request is represented by `messages.Request`:
```
{
  "requestID": 3,
  "sketchID": 1,
  "parallelism": 6,
  "params": ["", "2", "0.01"],
  "qUID": "query-001"
}
```

The `params` array is interpreted according to the request type:

|`requestID`|Meaning|Parameters|
|-----------|-------|----------|
|`1`|Initialize a synopsis, if none is currently active| `[memoryAmount, memoryIsKB, prefilterSizek, totalLayers, isOnline, seed]`|
|`2`| Remove the currently active synopsis | No parameters are read by the handler|
|`3`|Execute an estimate request| `[key, option, epsilon]`|

For `requestID = 1`, `sketchID = 1` selects the RUS synopsis. Note that the job already creates a default synopsis when each SynopsesMaintenance operator opens. Therefore, an initialization request is only applied when no synopsis is active; to replace the active synopsis, send a delete request (`requestID = 2`) before a new initialization request (`requestID = 1`).

For `requestID = 3`:

- **Per-Element Frequency**: set `key` to the target key. The other query parameters are not used for this branch and can be left as empty strings.
- **Frequency Moment**: set `key` to an empty string, `epsilon` to an empty string and `momentOption` to the desired statistic.
- **Heavy Hitter Set**: set `key` to an empty string, set `momentOption` and provide a non-empty `epsilon` threshold.

Supported `momentOptionValues`:

|`momentOption`|Statistic|
|--------------|---------|
|`0`|$L_0$ (number of distinct elements) |
|`1`|$L_1$ (total frequency of all elements)|
|`2`|$L_2$ (variance of the frequency distribution)|
|`3`|$L_3$ (sum of cubed frequencies)|
|`4`|Entropy style statistic $g(x)=xlog_2(x)$|

Use a distinct qUID for each logical query so that partial results are not combined with another query. For moment and per-element queries, the reducer sums partial estimates. For heavy-hitter queries, it combines candidate-frequency maps from the subtasks and filters the combined candidates using the aggregated threshold.

### **Evaluation**
The thesis summary reports the following evaluation on a 1.11 billion tuple stream:

- Heavy Hitter F1-score: **0.975** (Precision: **1.00**)
- Average Relative Per-Element Frequency Estimation Errror: **0.15%** 
- Moment Estimation Errors: **bellow 1%**
- Aggregate sketch-memory budget: **40 MB**, divided across 4 parallel sketch instances

These are reported experimental results, not results automatically produced by the default configuration in this repository. The checked-in startup configuration currently uses a 768 KB memory parameter. To make the evaluation reproducible, document the exact runtime configuration used for the reported experiment, how the Yelp stream was prepared/published to Kafka, the Flink worker/slot configuration.

### **Repository Layout**

```
src/main/java/
├── Flink193Thesis/
│   └── StreamingJob.java           # Flink job graph and Kafka wiring
├── Transformations/
│   ├── SynopsesMaintenance.java    # Per-subtask synopsis updates and requests
│   └── EstimateReduce.java         # Aggregates partial estimates
├── UniversalSketch/
│   ├── RUS.java
│   ├── RUS_Synopsis.java
│   ├── RAS.java
│   ├── Prefilter.java
│   ├── RA_SuCS.java
│   ├── RAC.java
│   ├── MomentEstimator.java
│   └── ...                         # Supporting sketch structures
├── messages/                       # Datapoint, Request, Estimation
└── sources/                        # Kafka source and sink wrappers
```

### **Current Implementation Notes**

- The application is configured for Java 8 and Flink 1.9.3; newer Flink versions may require API and connector changes.
- The runtime synopsis configuration is currently hard-coded in `SynospsisMaintenance.open()` rather than supplied as job arguments or an external configuration file (this was useful for the purposes of the thesis experiments however it may need change to better suit individual use cases)
- The one-argument convenience mode contains hard-coded Kafka topic and broker defaults. Use the seven-argument mode for other environments and remove/replace environment-specific defaults before sharing or deploying the application.
- The repository currently has no checked-in automated test suite or sample Kafka producer scripts.
- The RUS_Synopsis instance is held in a transient operator field; StreamingJob does not configure Flink checkpointing. The current code should not be assumed to provide durable synopsis recovery after task failure without further state/checkpoint integration.
