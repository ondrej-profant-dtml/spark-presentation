---
marp: true
theme: dtml
paginate: true

---

<!-- _class: title -->
<!-- _paginate: false -->

# Spark and PySpark
## Prague PyVo

<!-- _footer: "Ondřej Profant · data engineer, 2026-04-15" -->

<!--
Speaker notes:
- The goal of this talk is to explain Spark to a Python audience with little or no prior Spark experience.
- I do not want to sell Spark as a universal solution.
- I want to explain why it exists, what it is, how to think about it, and when to use it or avoid it.
-->

---

# I love PostgreSQL!

<div class="twocol center-text">

<div>

- JSON
- GIS / PostGIS
- full-text search
- indexes
- transactions
- reliability

</div>

<div>
<img src="assets/pg.svg" width="180">
</div>

</div>

<!--
Speaker notes:
- PostgreSQL is a safe harbor for many Python developers.
- It does an incredible amount in one package.
- The point is not to compare Spark against PostgreSQL directly.
- The point is: one machine can take you surprisingly far.
-->

---

# One machine is surprisingly powerful

- PostgreSQL
- DuckDB
- Polars
- Pandas

<!--
Speaker notes:
- Spark is not the first choice just because "there is data".
-->

---

<!-- _class: light-bg -->

# Spark exists because<br>one machine stops being enough

<!--
Speaker notes:
- This is the main framing of the whole talk.
- Spark is not interesting because it is a "big data buzzword".
- It is interesting because it solves situations where one machine is no longer enough:
  - capacity
  - time
  - or architecture
-->

---

# Where one machine hits a wall

- data no longer fits in RAM
- computation takes too long
- data already lives in object storage
- we want horizontal scaling

<!--
Speaker notes:
- This is the transition from the single-node world to the cluster world.
- It is not only about data size.
- Sometimes the data fits, but the computation is still too slow.
- Sometimes the problem is architectural: the data already lives in a data lake and the pipeline is distributed.
-->

---

# The cloud changed the economics of compute

- instead of 1 huge machine, we can use 100 smaller ones
  - don't buy / pay for cutting edge computer
- a cluster can exist only for the duration of a job
- in the cloud, compute is disposable
  - clusters can be created and destroyed on demand

<!--
Speaker notes:
- A single big server used to be the natural default.
- Today it is common to spin up a cluster for a while and then throw it away.
- That makes distributed processing practical, not just theoretical.
-->

---

<!-- _class: divider -->
<!-- _paginate: false -->

# What Spark is
## and what it is not

---

# Spark is a distributed compute engine

- it is not a database
- it is not storage
- it is not just a Python library
- it is an engine that runs on top of data

<!--
Speaker notes:
- This is one of the most important definitions.
- Spark typically reads data from Parquet, Delta, or object storage.
- It builds an execution plan, splits the work, and runs it on a cluster.
- The data usually lives elsewhere; Spark is the compute layer.
-->

---

# Spark typically sits on top of data in...

- file formats like Parquet and Delta Lake
- distributed storage systems
  - object storage (S3, ADLS, GCS)
  - distributed file systems (HDFS)

<!--
Speaker notes:
- Important for the mental model: Spark is not the storage layer.
- It is an engine on top of files or distributed storage.
- That is different from a classic database.
-->

---

# Driver vs Executors

<div class="twocol">

<div>

### Driver
- plans the work
- coordinates the job
- holds the application logic

</div>

<div>

### Executors
- run tasks
- process data
- run in parallel

</div>

</div>

<!--
Speaker notes:
- This is the most important mental model for beginners.
- Driver = the brain.
- Executors = the workers.
- Without this, it is hard to explain lazy evaluation, shuffle, and performance.
-->

---

# Spark architecture in one picture

<div class="center-text">

![w:500](./assets/spark-architecture.png)

</div>

<!--
Speaker notes:
- This replaces the two previous slides about partitions and the mental model.
- Use the image to explain:
  - the driver as the control plane
  - worker nodes doing the actual computation
  - data being split into partitions
- One nuance: the image says "master node", which is fine historically, but in the talk I would mostly say driver / cluster manager / workers.
- Also clarify that this is the runtime / execution view, not storage partitioning in Delta Lake.
-->

---

<!-- _class: divider -->
<!-- _paginate: false -->

# Why analytics reads a lot of data
## and why that is not a bug

---

# OLTP vs OLAP

<div class="twocol">

<div>

### OLTP (Online Transaction Processing)
- many small queries
- find one specific row
- indexes
- low latency
- example: `find order by id`

</div>

<div>

### OLAP (Online Analytical Processing)
- read large parts of the data
- aggregations
- joins
- throughput
- example: `daily revenue by country for the last 12 months`

</div>

</div>

<!--
Speaker notes:
- OLTP = e-shop, order detail, lookup by UUID.
- OLAP = revenue by month, retention, feature engineering, reporting.
- This is a key mental switch for the audience.
-->

---

# Analytics often means scanning data

- `group by`
- `join`
- aggregations over long time ranges
- reporting over large parts of the dataset

<!--
Speaker notes:
- In analytics, you often cannot solve the problem with one index lookup.
- You need to read a large part of the data and compute something over it.
- That is why throughput and sequential reading matter.
-->

---

# With large data, throughput wins

- random access is expensive
- sequential reading is natural
- how data is stored matters
  - columnar formats
  - data layout

<!--
Speaker notes:
- This is a good bridge to Parquet.
- With large data, the winner is often not the system that finds one row fastest.
- The winner is the system that can scan a huge amount of data efficiently.
-->

---

# Data representation (row vs columnar)

<div class="center-text">

![w:750](./assets/columnar.webp)

</div>

---

<!-- _class: divider -->
<!-- _paginate: false -->

# Distributed computing
## is not just "more CPU"

---

# Historical note: MapReduce

- split work across many machines
- combine intermediate results
- survive failures
- but classic Hadoop was cumbersome

<!--
Speaker notes:
- Do not go too deep here.
- The point is that Spark did not appear out of nowhere.
- MapReduce showed that distributed computing was possible.
- Spark brought a more convenient execution model and better ergonomics.
-->

---

# Average of averages is wrong

Worker 1: `[10, 20, 30]` → avg = `20`  
Worker 2: `[150, 150]` → avg = `150`

Naively:

**(20 + 150) / 2 = 85 ❌**

<!--
Speaker notes:
- First show the wrong intuition on its own.
- This is what many people would do naturally.
- The point is to make the mistake obvious before showing the correct distributed approach.
-->
---

# Correct distributed average

Worker 1: `[10, 20, 30]` → returns `(sum=60, count=3)`  
Worker 2: `[150, 150]` → returns `(sum=300, count=2)`

Then combine the partial results:

**sum = 60 + 300 = 360**  
**count = 3 + 2 = 5**  
**avg = 360 / 5 = 72 ✅**

- not every operation can be split naively

<!--
Speaker notes:
- Now show the correct approach in more detail.
- Each worker must return two values: sum and count.
- Only after combining both sums and both counts can we compute the final average.
- This is a good moment to say that distributed computing is not only about speed, but also about correctness.
-->

---

# Shuffle = the expensive part of Spark

<div class="twocol">

<div>

### Why it is expensive
- data must be redistributed
- it goes over the network
- intermediate results are often materialized
- coordination costs time

</div>

<div>

### What typically causes it
- `groupBy`
- `join`
- `distinct`
- `orderBy`
- `repartition`

</div>

</div>

<!--
Speaker notes:
- This is probably the most practical performance takeaway.
- In Spark, moving data is often more expensive than the actual arithmetic.
- If the audience remembers only one performance heuristic, let it be this one.
- Cheap work happens locally on partitions.
- Expensive work moves data between machines.
-->

---

<!-- _class: divider -->
<!-- _paginate: false -->

# How Spark thinks
## lazy evaluation and optimization

---

# Lazy evaluation

- Spark usually does not execute immediately
- it first builds a plan (DAG)

<div class="twocol">

<div>

### Transformations
- `select`
- `filter`
- `join`
- `groupBy`

</div>

<div>

### Actions -> execution
- `show()`
- `count()`
- `collect()`
- `write(...)`

</div>

</div>

<!--
Speaker notes:
- This combines the lazy evaluation idea with the transformations vs actions distinction.
- PySpark code often does not mean "do this now".
- It means "this is the recipe".
- Transformations build the plan.
- Actions trigger execution.
- In notebooks, it is easy to accidentally run the same job again and again.
-->

---

# Spark builds and optimizes a plan

<div class="twocol">

<div>

### Execution plan
- transformations form a DAG
- split into stages
- then into tasks
- tasks run on executors

</div>

<div>

### Optimization
- Catalyst optimizes data operations
- not "your Python"
- pushdown, pruning, join strategy
- best with DataFrame / SQL

</div>

</div>

<!--
Speaker notes:
- This combines the DAG, Catalyst, and practical consequence into one slide.
- No need to go too deep into internals.
- It is enough to explain that Spark builds a plan from your operations and then executes it.
- Shuffle boundaries often separate stages.
- Important correction to the mental model: Spark does not speed up Python as a language.
- It optimizes the logical and physical plan of DataFrame / SQL operations.
- The practical takeaway is: stay in DataFrame / SQL land when possible.
-->

---

<!-- _class: divider -->
<!-- _paginate: false -->

# Data layout matters
## almost as much as the engine

---

# Parquet

- columnar format
- read only the columns you need
- better compression
- natural format for analytics

![w:750](./assets/columnar.webp)
<!--
Speaker notes:
- If I need 2 columns out of 50, I do not want to read all 50.
- That is one of the main advantages of Parquet over CSV.
-->

---

# Storage partitioning

- data is often partitioned by date / country / tenant
- filters can skip large groups of files
- bad partitioning can hurt performance

<!--
Speaker notes:
- Important to distinguish execution partitions from storage partitioning.
- Storage layout is a design decision, not an implementation detail.
-->

---

# Delta Lake


<div class="twocol">

<div>

- ACID on top of files
- transaction log
- versioning
- time travel
- schema enforcement / evolution

</div><div>

![w:750](./assets/delta-lake.png)

 </div></div>
<!--
Speaker notes:
- Delta Lake is an attempt to bring some database comfort into the file-based world.
- If the demo writes to Delta, this is a good bridge between theory and practice.
-->

---

# Small files problem

- the problem is not only "too much data"
- it is also "too many small files"
- every file has overhead
- that is why compaction matters

<!--
Speaker notes:
- This is more of a backup / advanced detail.
- If time is short, this slide can be skipped.
-->

---

<!-- _class: divider -->
<!-- _paginate: false -->

# PySpark
## Python steering wheel, different engine

---

# PySpark = Python API on top of Spark

- the Spark engine historically runs mostly in the JVM
- PySpark is the Python interface
- that is convenient
- but there is a boundary between two runtime worlds

<!--
Speaker notes:
- Simple phrasing: Python steering wheel, but the engine is elsewhere.
- This explains why some things hurt more than in a pure Python world.
-->

---

# Why to be careful with Python UDFs

- Spark understands and optimizes built-in functions
- Python UDFs are often slower
- they are sometimes necessary
- but they should not be your first reflex

<!--
Speaker notes:
- Do not say "UDFs are evil".
- Better: use them when you really need them.
- Otherwise prefer built-in expressions and SQL.
-->

---

# Arrow improved the Python bridge

- columnar in-memory representation
- more efficient transfer between JVM and Python
- important for Pandas UDFs and interoperability

<!--
Speaker notes:
- No need to go deep into internals.
- The key point is: Arrow reduced the cost of the bridge between Spark and Python.
-->

---

# Practical recommendation

1. built-in Spark functions
2. SQL expression
3. Pandas UDF, when it makes sense
4. Python UDF as a fallback

<!--
Speaker notes:
- This is a very practical slide.
- Good as a concrete recommendation the audience can take away.
-->

---

# Create the first table

<div class="twocol">

<div>

### Python
```python
orders = spark.createDataFrame(
    [
        ("u1", "CZ", 120),
        ("u2", "CZ", 80),
        ("u3", "DE", 200),
    ],
    ["user_id", "country", "amount"],
)
```

</div>

<div>

### SQL
```sql
CREATE OR REPLACE TEMP VIEW orders AS
SELECT * FROM VALUES
  ('u1', 'CZ', 120),
  ('u2', 'CZ', 80),
  ('u3', 'DE', 200)
AS orders(user_id, country, amount);
```

</div>

</div>

<!--
Speaker notes:
- First concrete PySpark example.
- Keep it intentionally small and readable.
- The point is to show that Spark DataFrames feel familiar to Python users.
- The SQL version is a bit more verbose, but it makes the equivalence visible.
-->

---

# Filter and aggregate

<div class="twocol">

<div>

### Python
```python
summary = (
    orders
    .filter("amount >= 100 AND country = 'CZ'")
    .groupBy("country")
    .avg("amount")
)
```

```python
filter(
    (F.col("amount") >= 100) & (F.col("country") == "CZ")
)
```

</div>

<div>

### SQL
```sql
SELECT
  country,
  AVG(amount) AS avg_amount
FROM orders
WHERE amount >= 100
  AND country = 'CZ'
GROUP BY country;
```

</div>

</div>

<!--
Speaker notes:
- This is a good place to remind the audience that these are transformations.
- Spark is still building a plan here.
- Nothing has to execute yet.
- Also show that SQL is a first-class way to express the same logic.
-->

---

# Trigger execution with an action

<div class="twocol">

<div>

### Python
```python
summary.show()
```

</div>

<div>

### SQL
```python
spark.sql("""
SELECT country, AVG(amount) AS avg_amount
FROM orders
WHERE amount >= 100
GROUP BY country
""").show()
```

</div>

</div>

<!--
Speaker notes:
- Tiny slide on purpose.
- This connects directly to the earlier lazy evaluation slide.
- The action is what actually triggers execution.
- In both cases, `show()` is the action.
-->

---

# Add a second table and join

<div class="twocol">

<div>

### Python
```python
users = spark.createDataFrame(
    [
        ("u1", "Alice"),
        ("u2", "Bob"),
        ("u3", "Clara"),
    ],
    ["user_id", "name"],
)

result = orders.join(users, on="user_id")
```

</div>

<div>

### SQL
```sql
CREATE OR REPLACE TEMP VIEW users AS
SELECT * FROM VALUES
  ('u1', 'Alice'),
  ('u2', 'Bob'),
  ('u3', 'Clara')
AS users(user_id, name);

SELECT *
FROM orders
JOIN users USING (user_id);
```

</div>

</div>

<!--
Speaker notes:
- Show that joins look natural in both the DataFrame API and SQL.
- This is also a good moment to remind the audience that joins often imply shuffle.
-->

---

# Write the result

<div class="twocol">

<div>

### Python
```python
(
    result.write
    .format("delta")
    .mode("overwrite")
    .save("out/orders")
)
```

</div>

<div>

### SQL
```sql
CREATE OR REPLACE TABLE joined_orders
USING delta
AS
SELECT *
FROM orders
JOIN users USING (user_id);
```

</div>

</div>

<!--
Speaker notes:
- End the mini-story with something production-like: writing the result.
- This connects the examples back to Parquet / Delta and batch pipelines.
- If needed, mention that the exact write target depends on the environment.
-->

---

<!-- _class: divider -->
<!-- _paginate: false -->

# When to use Spark
## and when not to

---

# When to use Spark

<div class="twocol">

<div>

### Use Spark when...
- one machine is not enough
- the data lives in a data lake / object storage
- you need robust ETL
- you want horizontal scaling
- you need fault tolerance

</div>

<div>

### Often do not use Spark when...
- the data comfortably fits on one machine
- the problem is small or one-off
- cluster overhead is larger than the computation
- you mainly need local exploration

</div>

</div>

<!--
Speaker notes:
- This combines the "yes" and "no" slides into one comparison.
- Spark is a standard answer for scale-out batch processing.
- This also increases the credibility of the whole talk.
- Spark is not a hammer for everything.
-->

---

# Alternatives

<div class="twocol">

<div>

### Single-node
- Polars
- DuckDB
- PostgreSQL

</div>

<div>

### Distributed
- Spark
  - [Sail](https://github.com/lakehq/sail): Spark implementation in Rust
- Dask

</div>

</div>

<!--
Speaker notes:
- Do not present this as a tool war.
- Present it as a map of the space.
- Polars / DuckDB / PostgreSQL are often the better answer for smaller problems.
-->

---

<!-- _class: light-bg -->

# Rule of thumb

<div class="big-message">

If it fits on one machine,<br>don't reach for Spark first.

</div>

<!--
Speaker notes:
- This is a good memorable slide.
- But also add: once one machine is no longer enough, Spark becomes a very important standard tool.
-->

---

<!-- _class: divider -->
<!-- _paginate: false -->

# Summary

---

# What to take away

- Spark = distributed compute engine
- PySpark = Python API on top of Spark
- core mental model:
  - driver
  - executors
- best results usually come from:
  - DataFrame / SQL
  - Parquet / Delta

<!--
Speaker notes:
- This is the main summary.
- If you want, you can repeat once more here that Spark is not a database.
-->

---

<!-- _class: no-fragment -->

# Questions?

**Contact:**
* 📧 ondrej.profant@datamole.ai
* 🌐 datamole.ai

<!--
Speaker notes:
- If there is time, you can jump back to the backup slides depending on the questions.
-->

---

<!-- _class: dark-bg -->

# Final message

<div class="big-message">

Spark is the answer to the question:<br>**what if one machine is no longer enough?**

</div>

<!--
Speaker notes:
- And immediately add:
- If one machine is enough, there is often a simpler tool.
- That is the most honest framing for a PyVo audience.
-->


---

# Backup: stage vs task

- **stage** = a larger chunk of the plan
- **task** = concrete work on one partition
- shuffle boundaries often separate stages

<!--
Speaker notes:
- Backup slide for questions.
- It does not have to appear in the main flow.
-->

---

# Backup: data skew

- some keys have much more data than others
- one executor then gets a disproportionate amount of work
- result: slow job and stragglers

<!--
Speaker notes:
- Good backup slide for a more experienced audience.
- Typical problem in `groupBy` and joins.
-->

---

# Backup: broadcast join

- a small table can be copied to all executors
- this can avoid a costly shuffle of the large table
- join strategy has a big impact on performance

<!--
Speaker notes:
- Another good backup slide.
- Useful if someone asks about join performance.
-->

---

# Backup: why `collect()` hurts

- it pulls data back to the driver
- fine for small results
- bad idea for large datasets
- large results should usually be written out, not pulled into a notebook

<!--
Speaker notes:
- Practical advice that a Python audience will appreciate.
- A very common notebook mistake.
-->
