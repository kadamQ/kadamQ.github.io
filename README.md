# Teaching materials

Static GitHub Pages material for Big Data Management and Processing.

- [Course topic directory](https://kadamq.github.io/bigdata/)
- [Hadoop topics](https://kadamq.github.io/bigdata/hadoop/)
- [DAGs, Hive and Tez](https://kadamq.github.io/bigdata/dag-hive-tez/)
- [Apache Spark topics](https://kadamq.github.io/bigdata/spark/)

The site uses ordinary editable HTML, shared styles and vanilla JavaScript; no build step is required. Each topic has its own `index.html`. The original Hadoop/Spark overview routes preserve earlier section bookmarks using the `legacy-routes` maps and `assets/course.js`.

Validate local links and fragments before publishing:

```bash
python tools/validate_site.py
```

Runnable code, data and detailed instructions are in `bigdata/hadoop/lab/` and `bigdata/spark/lab/`. The Spark ZIP must be refreshed whenever its lab files change. Its verification notes distinguish fixed expected batch results from timing-dependent streaming observations.

The existing GitHub Actions workflow publishes the root of `main` to GitHub Pages.
