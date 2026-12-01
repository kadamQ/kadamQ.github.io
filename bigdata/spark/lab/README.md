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

## Check the results automatically

With the same virtual environment active:

```bash
PYSPARK_PYTHON="$PWD/.venv/bin/python" \
  python -m unittest -v test_spark_lab
```

The five integration checks execute real Spark work. They verify the eight-to-seven row filter, the three independently calculated totals/counts/averages, the SQL result, unequal-partition weighted aggregation, and the word count. There are no mocked Spark operations.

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
- `requests.csv`: eight input rows, including one missing duration.
- `expected-summary.csv`: the three hand-calculated result rows for comparison.
- `words.txt`: five-word input shared with the Hadoop word-count exercise.
- `requirements.txt`: pinned PySpark version.
- `test_spark_lab.py`: five integration checks.
- `verified-run.txt`: captured successful program output from the stated verification environment, with the computer-specific CSV path abbreviated as `<lab-directory>`.

Runtime and execution details are evidence for this lab, not a cluster capacity or performance test.
