# Spark systems lab

This small lab accompanies the Spark chapter at <https://kadamq.github.io/bigdata/spark/>. It follows the Hadoop HDFS/YARN/Java MapReduce chapter and runs an equivalent aggregation in three forms: PySpark DataFrames, Spark SQL, and an optional RDD program.

## Runtime and setup

The teaching baseline is **Apache Spark / PySpark 4.3.0**, pinned in `requirements.txt`. Use **Python 3.11 or newer** and a supported JDK. Spark 4.3 supports Java 17, 21, and 25; the **JDK 17 already used by the Hadoop 3.5.0 chapter is suitable**. Keep the existing Hadoop `JAVA_HOME`; no edit to your shell profile or Hadoop configuration is needed. The official requirements are documented in the [Spark 4.3 overview](https://spark.apache.org/docs/4.3.0/) and [PySpark installation guide](https://spark.apache.org/docs/4.3.0/api/python/getting_started/install.html).

On Windows, use an Ubuntu terminal inside **WSL2**. Ubuntu 24.04 includes a suitable Python 3.12. Run every command below in that Linux terminal, including virtual-environment activation. Linux and macOS can use their normal terminals with the same commands. This lab was executed on Linux with Python 3.12.14 and OpenJDK 21.0.13.1; JDK 17 support is documented by Apache, not an additional runtime tested here.

First check the interpreters:

```bash
python3 --version
java -version
```

If the needed packages are missing on Ubuntu 24.04, install them:

```bash
sudo apt update
sudo apt install python3 python3-venv openjdk-17-jdk
```

Python 3.10, the default in some older Ubuntu releases, is too old for this pinned Spark release. Install a supported Python before continuing.

Extract the download and open the directory containing this README. Create a fresh virtual environment:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -c 'import pyspark; print(pyspark.__version__)'
```

The last command should print `4.3.0`. Installation downloads several hundred megabytes because it includes the Spark runtime and bundled Hadoop client libraries. The basic lab needs no separate pandas, Arrow, Hive server, HDFS service, or YARN cluster.

## Run

```bash
PYSPARK_PYTHON="$PWD/.venv/bin/python" \
  spark-submit --master 'local[2]' spark_lab.py --rdd --wordcount
```

`local[2]` allows two local task threads. It does not create two machines or a YARN cluster. The script accepts the master selected by `spark-submit`; it does not overwrite that setting in the Python code.

To inspect the Spark web UI while the application is still running:

```bash
PYSPARK_PYTHON="$PWD/.venv/bin/python" \
  spark-submit --master 'local[2]' spark_lab.py --rdd --wordcount --pause
```

Open the address printed by the program, usually <http://localhost:4040>. Inspect **Jobs**, **Stages**, **SQL**, and **Storage**, then press Enter in the terminal to release the cache and stop Spark. `--pause` requires an interactive terminal. Without it, the UI closes when the program finishes.

## Data and expected results

`requests.csv` contains eight observations. The last row has no response time. The program supplies an explicit schema (`path STRING`, `response_ms DOUBLE`) and removes rows whose path or response time is null. **Eight input rows become seven valid rows.** It does not treat the missing value as a zero-millisecond request.

Both the DataFrame and SQL results are:

| path | total_ms | request_count | avg_ms | avg_from_parts |
| --- | ---: | ---: | ---: | ---: |
| /courses | 200.0 | 2 | 100.0 | 100.0 |
| /library | 120.0 | 2 | 60.0 | 60.0 |
| /search | 120.0 | 3 | 40.0 | 40.0 |

The optional RDD result has the same three averages. It reduces `(sum, count)` pairs and divides once after combining them. This preserves the weight of each request. For example, if one partition contains `/search` values 10 and 20, and another contains 90, averaging the two partial averages gives `(15 + 90) / 2 = 52.5`, which is wrong. Combining their sums and counts gives `(30 + 90) / (2 + 1) = 40`.

`words.txt` contains the same small text for a Java MapReduce/PySpark comparison:

```text
hadoop spark hadoop
spark data
```

The optional word-count result is `data: 1`, `hadoop: 2`, `spark: 2`. The Spark version uses `textFile → flatMap → map → reduceByKey`; the previous Hadoop `JavaWordCount` mapper/reducer can answer the same question over this file. This demonstrates differences in program structure, not a meaningful speed benchmark on five words.

## What to notice in the program

1. `spark.read.schema(...).csv(...)` uses a known schema instead of inferring one.
2. `filter`, `groupBy`, `agg`, and `withColumn` describe a computation. The group-by is a **DataFrame aggregation**, not the RDD `groupByKey` operation.
3. `count` and `show` are actions. The optional `collect` calls return only the three keys in the supplied fixtures; do not copy this pattern for an unbounded production result.
4. `clean.cache()` requests persistence. The following `clean.count()` evaluates all valid rows, materializing the cache as space permits. The script then reuses that data for DataFrame, SQL, and optional RDD computations. This is a demonstration of reuse; caching seven rows is not a performance recommendation.
5. `summary.explain(mode="formatted")` displays the plan before the aggregation result is requested. In the verified run it showed `InMemoryTableScan`, partial `HashAggregate`, `Exchange`, final `HashAggregate`, and `AdaptiveSparkPlan`. IDs and formatting can differ between runs.
6. `Exchange` marks data redistribution. The script starts with four SQL shuffle partitions for this small teaching example. Adaptive Query Execution is left enabled, so the final number of tasks can differ. The sorted display and repeated actions also create additional work. Do not expect a fixed job/stage count from a conceptual drawing.
7. `createOrReplaceTempView` makes the cleaned DataFrame available to Spark SQL in this session. It does not require Hive, create a permanent database table, or save the data.
8. The `finally` block calls `unpersist` and `spark.stop()` to release resources, including after an error.

DataFrame `cache()` defaults to `MEMORY_AND_DISK_DESER`; RDD `cache()` defaults to `MEMORY_ONLY`. The first allows cached partitions on local disk when they cannot stay in memory. Shuffle writes and execution spills are separate reasons for disk I/O. Spark does not keep every dataset entirely in RAM. See the [DataFrame API](https://spark.apache.org/docs/4.3.0/api/python/reference/pyspark.sql/dataframe.html), [RDD persistence guide](https://spark.apache.org/docs/4.3.0/rdd-programming-guide.html#rdd-persistence), and [SQL tuning guide](https://spark.apache.org/docs/4.3.0/sql-performance-tuning.html).

## Extend the CSV analysis

`dataframe_analysis.py` reuses `read_requests` and `clean_requests` from the base lab. It adds projection, a derived seconds column, a threshold filter, per-path minimum/maximum, global descriptive statistics, and an equivalent temporary-view SQL query:

```bash
PYSPARK_PYTHON="$PWD/.venv/bin/python" \
  spark-submit --master 'local[2]' dataframe_analysis.py --pause
```

Omit `--pause` for an unattended run. It reads Enter from the controlling terminal (`/dev/tty`) because `spark-submit` does not forward standard input to its Python child; use an interactive Linux, macOS, or WSL terminal. The explicit schema remains `path STRING, response_ms DOUBLE`; the eight input rows become seven rows after excluding null paths or durations. This cleaning rule addresses missing values only. It is not a general validator for arbitrary response logs; unlike the stricter whole-millisecond Hadoop parsing exercise, it does not reject every other invalid value.

`select` keeps the request fields; `withColumn` derives `response_seconds = response_ms / 1000`. The exercise defines a slow request as `response_ms >= 80`: the filter returns `/courses` at 80 and 120 ms and `/search` at 90 ms. This threshold is a teaching choice.

Both the grouped DataFrame result and SQL result contain:

| path | total_ms | request_count | min_ms | max_ms | avg_ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| /courses | 200.0 | 2 | 80.0 | 120.0 | 100.0 |
| /library | 120.0 | 2 | 50.0 | 70.0 | 60.0 |
| /search | 120.0 | 3 | 10.0 | 90.0 | 40.0 |

Across all seven observations, the total is **440 ms** and the mean is **440/7 ≈ 62.857143 ms**. `select("response_ms").summary("count", "mean", "stddev", "min", "max")` reports count 7, that mean, sample standard deviation approximately 39.036003 ms, minimum 10 ms, and maximum 120 ms. The global mean is weighted by requests; averaging the three path means would instead give 66.666667 ms. The [summary API](https://spark.apache.org/docs/4.3.0/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.summary.html) is intended for exploratory statistics.

### Observe the execution in the Spark UI

While the program waits at `--pause`, open its printed UI address. Find these job groups in **Jobs**; open their details and follow the linked stages and SQL executions:

| Job group | What the program asks Spark to execute |
| --- | --- |
| `analysis-input` | Count input rows and materialize the cleaned cache. |
| `analysis-projection` | Display selected fields and the converted seconds column. |
| `analysis-slow` | Display the three requests meeting the threshold. |
| `analysis-grouped` | Display per-path aggregates after printing their physical plan. |
| `analysis-summary` | Display statistics over all observed response times. |
| `analysis-sql` | Display the same grouped statistics through `analysis_requests`, a temporary view. |

Record one observation that supports each statement: the cleaned rows were reused (**Storage** and a cached scan in **SQL**); grouping redistributed data (`Exchange` and shuffle metrics); stages ran tasks over partitions (**Stages**). A job group can contain several jobs. Sorting the displayed rows adds work, and Adaptive Query Execution can change task counts. Report the counts you observe rather than expecting one fixed diagram. Compare the projection/filter plan with the grouped plan. `explain` inspects a plan; `show` and `count` request results. Press Enter to release the cache and stop Spark. See Apache's [monitoring guide](https://spark.apache.org/docs/4.3.0/monitoring.html).

## Generated events with Structured Streaming

Run the independent streaming example in the same environment:

```bash
PYSPARK_PYTHON="$PWD/.venv/bin/python" \
  spark-submit --master 'local[2]' structured_streaming.py --seconds 20
```

The built-in `rate` source requests five events per second in two source partitions. Each event supplies a timestamp and increasing `value`. The example derives `/search`, `/courses`, or `/library` from `value % 3` and a synthetic duration from `(value % 100) + 10`. No network service or external event producer is needed.

The query groups by path and maintains `request_count`, `total_ms`, and `avg_ms` over all events processed so far. The console sink uses **complete** output mode and a two-second processing-time trigger. Each printed table is the full current aggregate, so do not sum successive tables. The groups represent lifetime totals, not two-second event-time windows. This fixture has only three possible keys; grouping an unrestricted key space would need a separate discussion of state growth.

The first batch may be empty. Startup, scheduling, and batch duration affect how many rows are observed before shutdown, so there is no fixed final count or batch count. `--seconds` controls the wait after query startup; process startup and cleanup take additional time. Increase the positive integer duration to inspect the live **Structured Streaming** UI tab. A trigger interval is a scheduling target, not a guarantee that every batch finishes within two seconds.

Each invocation creates its own temporary checkpoint. The `finally` blocks stop the query before deleting that directory, then stop Spark. Consequently each invocation begins a fresh demonstration; the example does not test restart recovery or production delivery guarantees. The console sink, and the memory sink used by the tests, are small-data debugging tools that collect output at the driver. They do not establish end-to-end exactly-once delivery. See Apache's [Structured Streaming guide](https://spark.apache.org/docs/4.3.0/streaming/apis-on-dataframes-and-datasets.html) for source options, output modes, sinks, triggers, and checkpoint recovery requirements.

**[Hadoop Streaming](https://hadoop.apache.org/docs/r3.5.0/hadoop-streaming/HadoopStreaming.html) is different:** it launches mapper/reducer executables for a MapReduce job using standard input and standard output. It does not by itself turn that job into an indefinitely running event query. This example uses Spark **Structured Streaming**, its DataFrame API, and state across micro-batches.

## Check the results automatically

With the same virtual environment active:

```bash
PYSPARK_PYTHON="$PWD/.venv/bin/python" \
  python -m unittest -v test_spark_lab
```

The five integration checks execute real Spark work. They verify the eight-to-seven row filter, the three independently calculated totals/counts/averages, the SQL result, unequal-partition weighted aggregation, and the word count. There are no mocked Spark operations.

Run the base checks and all extensions together:

```bash
PYSPARK_PYTHON="$PWD/.venv/bin/python" \
  python -m unittest discover -v
```

The seven additional checks verify unit conversion, the inclusive 80 ms threshold, grouped statistics, equivalent SQL, global statistics, missing path/duration handling, and state across two streaming batches. The streaming check atomically places known JSON files into a temporary input directory and calls `processAllAvailable()` before checking a memory table. Its expected values are independent of wall-clock timing. It does not call `processAllAvailable()` on the endless rate source. The observed verification results and CLI output are recorded in `extension-verified-run.txt`.

## Local troubleshooting

If Spark reports `Cannot assign requested address` while starting `sparkDriver`, a container, VPN, or hostname configuration may advertise an address that this computer cannot bind. For this **local-only** run, try:

```bash
SPARK_LOCAL_IP=127.0.0.1 PYSPARK_PYTHON="$PWD/.venv/bin/python" \
  spark-submit --master 'local[2]' spark_lab.py --rdd --wordcount
```

The same `SPARK_LOCAL_IP=127.0.0.1` prefix can be used on the test command. This was needed in the verification container. Do not carry loopback binding into a multi-machine cluster: remote executors must reach the driver. Spark documents the distinction between binding and advertised addresses in its [network configuration](https://spark.apache.org/docs/4.3.0/configuration.html#networking).

If the wrong Spark version starts, check that the virtual environment is active and that an inherited `SPARK_HOME` does not point to an older Spark installation. A shell-local `unset SPARK_HOME` lets the pip-installed launcher find its matching runtime; keep the Hadoop `JAVA_HOME` configuration.

An `Unable to load native-hadoop library ... using builtin-java classes` warning was emitted in the successful local run. It did not prevent these CSV, SQL, or RDD exercises from executing.

## Moving to YARN is a separate exercise

The local CSV path exists on this computer. A cluster needs data accessible to its executors, normally an HDFS URI or other shared storage. YARN additionally needs a Spark distribution with YARN support, a running Hadoop cluster, the cluster configuration exposed through `HADOOP_CONF_DIR` or `YARN_CONF_DIR`, suitable resources, and compatible Java/Python environments on the driver and executors. PySpark requires the same Python **minor version** on driver and workers. Merely changing `local[2]` to `yarn` does not satisfy those requirements.

Hadoop 3.5.0 and Spark 4.3.0 both support JDK 17. The local virtual environment is not automatically installed on every YARN node. See the official [YARN deployment guide](https://spark.apache.org/docs/4.3.0/running-on-yarn.html) and [Python dependency packaging guide](https://spark.apache.org/docs/4.3.0/api/python/tutorial/python_packaging.html) before attempting that extension.

## Files

- `spark_lab.py`: executable teaching example; optional `--rdd`, `--wordcount`, and `--pause` flags.
- `dataframe_analysis.py`: projection, filter, grouped/global statistics, SQL, and labeled UI jobs; optional `--csv` and `--pause` flags.
- `structured_streaming.py`: generated-event Structured Streaming demonstration; optional positive `--seconds` duration (default 20).
- `requests.csv`: eight input rows, including one missing duration.
- `expected-summary.csv`: the three hand-calculated result rows for comparison.
- `words.txt`: five-word input shared with the Hadoop word-count exercise.
- `requirements.txt`: pinned PySpark version.
- `test_spark_lab.py`: five integration checks.
- `test_spark_extensions.py`: seven integration checks, including deterministic streaming state across batches.
- `verified-run.txt`: captured successful program output from the stated verification environment, with the computer-specific CSV path abbreviated as `<lab-directory>`.
- `extension-verified-run.txt`: extension checks, analysis output, UI observations, and a timing-dependent streaming sample from the same runtime baseline.

Runtime and execution details are evidence for this lab, not a cluster capacity or performance test.
