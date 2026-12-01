# Big Data teaching topics

## Intent

Expand the existing English GitHub Pages teaching material from the supplied Hadoop and Spark slides, organized by conceptual dependencies instead of weeks. The user explicitly delegates the topic grouping. Preserve the existing visual style, worked examples, downloadable labs and public URLs.

## Approach

Split the two long lessons into focused, static HTML topic pages. Keep `/bigdata/hadoop/` and `/bigdata/spark/` as useful overview pages and preserve their previous section links through a visible link directory and hash redirects. A single course overview connects storage, resource management, execution graphs and practical analysis. This keeps direct links usable and gives each topic a manageable reading scope; merely adding more headings to the existing long pages would leave the navigation problem unresolved.

## Topic boundaries

- Hadoop overview; foundations and ecosystem; HDFS concepts and commands; YARN; MapReduce and aggregation; Java lab setup/run; optional Python Hadoop Streaming.
- DAGs, Hive and Tez as one bridge between Hadoop and Spark.
- Spark overview; architecture/data models/lazy execution; DataFrame analysis and Spark SQL; caching and UI observation; MapReduce comparison and review; runnable lab setup; Structured Streaming.

All existing lesson sections are retained. The HDFS commands page points to the environment setup first, and the Java lab points back to the HDFS upload step. Existing lab paths remain stable. English remains the teaching language.

## Additions

Add a worked DataFrame/SQL analysis of the existing eight-row request dataset (seven valid measurements), an explicit Spark UI observation exercise, and a generated-event Structured Streaming example. Supply runnable Python extensions with hand-checked expected batch results and real Spark verification. Distinguish Hadoop Streaming from Structured Streaming; retain the local-versus-cluster and memory-versus-disk qualifications already in the material. Hive/Tez remains a conceptual SQL-to-execution bridge, not a mandatory extra installation.

## Verification

Check all internal page, asset and fragment destinations, old bookmarked fragments, desktop/mobile navigation and the existing interactive examples. Execute existing and added Spark checks and the bounded streaming demo. Publish to the existing GitHub Pages repository and verify the deployment result.

## Scope decisions

The remaining material means the supplied Hadoop/Spark topics missing from the present site. Unrelated later-course topics are not inferred from older syllabi. Keep the existing pinned runtime unless actual compatibility evidence requires a change.
