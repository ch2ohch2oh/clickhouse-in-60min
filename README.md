# ClickHouse in 60 Minutes

This is a practical engineer's one-hour course to ClickHouse: what it is, when to use it, how to model data, how to query it, and what will bite you in production.

By the end, you should be able to:

- Decide whether ClickHouse is a good fit for a workload.
- Design a first `MergeTree` schema with reasonable partition and sort keys.
- Write common analytical queries and time-series rollups.
- Use materialized views, dictionaries, projections, and skipping indexes deliberately.
- Explain the operational tradeoffs around mutations, replication, consistency, and distributed queries.
- Debug the first layer of slow-query and ingestion problems with system tables.

Use the examples as patterns, not universal defaults. Real production choices should be validated against your query shapes, data volume, retention needs, and operational constraints.

## 1. The Mental Model

ClickHouse is a column-oriented OLAP database built for fast analytical queries over large datasets.

Use it when you need to:

- Scan, filter, group, and aggregate many rows quickly.
- Store event, log, metrics, trace, product analytics, financial tick, or audit data.
- Serve dashboards, exploratory analytics, customer-facing analytics, or real-time rollups.
- Ingest continuously while querying recent and historical data.

Do not treat it like a general-purpose OLTP database.

ClickHouse is usually the wrong primary system for:

- Small point updates by primary key.
- Multi-row transactions.
- Heavy foreign-key relational modeling.
- Request-path workflows that need strict row-level consistency.
- Replacing PostgreSQL or MySQL for mutable application state.

The core tradeoff: ClickHouse gives you extremely fast analytical reads and high ingest throughput by optimizing for immutable columnar parts, sparse indexes, compression, and background merges.

## 2. Why It Is Fast

ClickHouse performance mostly comes from five ideas.

**Columnar storage**

Data is stored by column, not by row. A query that reads `event_type`, `timestamp`, and `user_id` does not need to read a giant JSON blob or every other column.

**Tuple layout: relational row store vs ClickHouse**

In a traditional relational row-store database, a tuple is usually a physical row. The table:

```sql
(id UInt64, name String, age UInt8, city String)
```

is conceptually stored like this:

```text
Row 1: [id=1, name='Ana', age=31, city='NYC']
Row 2: [id=2, name='Ben', age=42, city='SF']
Row 3: [id=3, name='Cam', age=28, city='LA']
```

The physical layout is row-oriented:

```text
[id, name, age, city][id, name, age, city][id, name, age, city]
```

That layout is excellent for OLTP work: fetch one user, update one account, check one order, or return a complete record by primary key.

ClickHouse keeps the logical idea of a row, but it does not store the row as the main physical unit. It stores each column separately:

```text
id:   [1, 2, 3]
name: ['Ana', 'Ben', 'Cam']
age:  [31, 42, 28]
city: ['NYC', 'SF', 'LA']
```

Inside a `MergeTree` part, each column has its own compressed data streams and mark metadata. A query like this:

```sql
SELECT city, avg(age)
FROM users
GROUP BY city;
```

can read mostly `city` and `age`, skipping `id` and `name` entirely. ClickHouse reconstructs logical tuples only when the query result needs them.

The short version:

```text
Relational row store: tuples are stored as physical rows.
ClickHouse: tuples are logical; physical storage is column by column.
```

**Compression**

Columns of similar values compress well. Low-cardinality strings, sorted timestamps, numeric counters, and enums can become much smaller than row-store equivalents.

**Vectorized execution**

ClickHouse processes chunks of column values at a time instead of row by row.

**Sparse primary index**

The primary key is not a uniqueness constraint. It is a physical sorting key plus sparse index that helps ClickHouse skip data ranges.

**Immutable parts and background merges**

Inserts create data parts. Background merge processes compact parts over time. This makes ingestion fast but affects update/delete semantics.

## 3. The Most Important Table Engine

Most production tables use the `MergeTree` family.

```sql
CREATE TABLE events
(
    event_date Date,
    event_time DateTime,
    user_id UInt64,
    session_id String,
    event_type LowCardinality(String),
    properties JSON,
    amount Decimal(12, 2)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_type, event_date, user_id, event_time);
```

Key clauses:

- `ENGINE = MergeTree`: the standard storage engine family.
- `PARTITION BY`: coarse data grouping, usually by day, month, or tenant plus time.
- `ORDER BY`: the physical sort key and primary skip index.
- `PRIMARY KEY`: optional; defaults to `ORDER BY`. In ClickHouse, primary key does not enforce uniqueness.

The `ORDER BY` clause is one of the most important design decisions in ClickHouse.

## 4. Pick `ORDER BY` Like an Engineer

Good `ORDER BY` keys match the most common filters and groupings.

For event analytics, common options:

```sql
ORDER BY (tenant_id, event_date, event_type, user_id, event_time)
ORDER BY (event_type, event_date, user_id, event_time)
ORDER BY (user_id, event_time)
```

Rules of thumb:

- Put high-selectivity columns that are commonly filtered early.
- Put time near the front if almost every query filters by time.
- Put tenant/customer/org ID first in multi-tenant systems.
- Avoid putting highly random columns first unless queries filter on them constantly.
- Keep the sort key reasonably short.
- Remember the key controls both skipping and compression.

Bad sort keys cause expensive scans. ClickHouse can scan fast, but it is not magic.

In a `MergeTree` table, `ORDER BY` determines the physical sort order of rows on disk inside each data part. For example:

```sql
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY (org_id, event_date, event_type, user_id)
```

means each part is sorted by:

```text
org_id -> event_date -> event_type -> user_id
```

This does not mean the whole table is one globally sorted file. The layout is closer to:

```text
Table
  -> Partition
     -> Part 1, sorted by ORDER BY
     -> Part 2, sorted by ORDER BY
     -> Part 3, sorted by ORDER BY
```

Background merges combine parts and preserve the same sort order in the merged part. The sort order is what lets ClickHouse build sparse index marks and skip large ranges when queries filter on the left side of the key.

This storage `ORDER BY` is also separate from query result ordering. If you need returned rows sorted, still use `ORDER BY` in the `SELECT`:

```sql
SELECT *
FROM events
ORDER BY event_time;
```

## 5. Partitions Are Not Indexes

Partitions are for lifecycle management and coarse pruning.

Good partition keys:

```sql
PARTITION BY toYYYYMM(event_date)
PARTITION BY toDate(event_time)
PARTITION BY (tenant_id, toYYYYMM(event_date)) -- only if tenant count is controlled
```

A partition is not one physical file. In a `MergeTree` table, a partition is a logical grouping of data parts. The storage hierarchy is closer to:

```text
Table
  -> Partition
     -> Part
        -> Column files / streams
```

For example, this partition expression:

```sql
PARTITION BY toYYYYMM(event_date)
```

puts rows from May 2026 into partition `202605`, rows from June 2026 into partition `202606`, and so on. But each partition can contain many data parts:

```text
events/
  202605_1_1_0/        -- one part in partition 202605
    columns.txt
    checksums.txt
    event_date.bin
    event_date.mrk*
    user_id.bin
    user_id.mrk*
    event_type.bin
    event_type.mrk*
    ...
  202605_2_2_0/        -- another part in partition 202605
    ...
  202606_3_3_0/        -- one part in partition 202606
    ...
```

Inserts create parts. Background merges combine smaller parts into larger parts within the same partition. A part belongs to exactly one partition, but a partition usually contains many parts.

Avoid creating too many partitions. Thousands or millions of tiny partitions are operationally painful.

Use partitions for:

- Dropping old data quickly.
- Moving data between disks or storage policies.
- Pruning obvious time ranges.

Example retention operation:

```sql
ALTER TABLE events DROP PARTITION 202601;
```

## 6. Inserts: Batch Them

ClickHouse likes large inserts.

Good:

```sql
INSERT INTO events FORMAT JSONEachRow
{"event_date":"2026-05-28","event_time":"2026-05-28 14:01:00","user_id":1,"session_id":"s1","event_type":"purchase","properties":{"plan":"pro"},"amount":"49.00"}
{"event_date":"2026-05-28","event_time":"2026-05-28 14:02:00","user_id":2,"session_id":"s2","event_type":"signup","properties":{"source":"ad"},"amount":"0.00"}
```

`JSONEachRow` means newline-delimited JSON: each line is one JSON object representing one row. It is convenient for event streams, logs, HTTP inserts, and app-generated batches because fields are named and order does not matter. It is not one giant JSON array.

Bad:

- Inserting one row at a time at high frequency.
- Creating many tiny parts.
- Letting background merges fall behind.

Typical ingestion sources:

- Kafka via Kafka engine plus materialized views.
- Batch files in S3, GCS, local disk, or object storage.
- Application services using HTTP or native clients.
- CDC or ETL tools from OLTP systems.

For app-driven ingestion, buffer events and insert in batches.

## 7. Query Basics

ClickHouse SQL looks familiar but has many analytical extensions.

```sql
SELECT
    event_type,
    count() AS events,
    uniqExact(user_id) AS exact_users,
    uniq(user_id) AS approx_users,
    sum(amount) AS revenue
FROM events
WHERE event_date >= today() - 7
GROUP BY event_type
ORDER BY revenue DESC
LIMIT 20;
```

Common functions:

```sql
count()
sum(x)
avg(x)
min(x)
max(x)
uniq(x)       -- approximate distinct
uniqExact(x)  -- exact distinct, more memory
quantile(0.95)(duration_ms)
topK(10)(event_type)
argMax(value, timestamp)
argMin(value, timestamp)
```

Conditional aggregate functions are first-class:

```sql
SELECT
    count() AS all_events,
    countIf(event_type = 'purchase') AS purchases,
    sumIf(amount, event_type = 'purchase') AS purchase_revenue
FROM events
WHERE event_date = today();
```

## 8. Time-Series Patterns

Bucket timestamps with `toStartOfInterval`, `toStartOfMinute`, `toStartOfHour`, or `toDate`.

```sql
SELECT
    toStartOfInterval(event_time, INTERVAL 5 minute) AS bucket,
    count() AS events
FROM events
WHERE event_time >= now() - INTERVAL 1 day
GROUP BY bucket
ORDER BY bucket;
```

Fill missing buckets:

```sql
SELECT
    bucket,
    count() AS events
FROM
(
    SELECT toStartOfMinute(event_time) AS bucket
    FROM events
    WHERE event_time >= now() - INTERVAL 1 hour
)
GROUP BY bucket
ORDER BY bucket
WITH FILL
    FROM toStartOfMinute(now() - INTERVAL 1 hour)
    TO toStartOfMinute(now())
    STEP INTERVAL 1 minute;
```

## 9. Data Types You Should Know

Use tight types. They improve speed and compression.

Common types:

- `UInt8`, `UInt16`, `UInt32`, `UInt64`
- `Int8`, `Int16`, `Int32`, `Int64`
- `Float32`, `Float64`
- `Decimal(P, S)` for money or exact decimal values
- `String`
- `FixedString(N)` for fixed-width binary-ish values
- `Date`
- `DateTime`
- `DateTime64` for sub-second timestamps
- `UUID`
- `Array(T)`
- `Tuple(...)`
- `Map(K, V)`
- `Nullable(T)`
- `LowCardinality(T)`
- `Enum8`, `Enum16`
- `JSON`

Important notes:

- Prefer `LowCardinality(String)` for repeated string dimensions like event names, country codes, platforms, and statuses.
- Avoid `Nullable` unless you need it. It adds overhead and complicates expressions.
- Prefer `DateTime64` when millisecond or microsecond precision matters.
- Use `Decimal` for money. Do not use floats for exact financial values.
- Semi-structured data is useful, but frequently filtered fields deserve real columns.

## 10. JSON and Semi-Structured Data

ClickHouse can store and query JSON, but performance depends on access patterns.

Example:

```sql
CREATE TABLE raw_events
(
    event_time DateTime,
    event_type LowCardinality(String),
    payload JSON
)
ENGINE = MergeTree
ORDER BY (event_type, event_time);
```

Query:

```sql
SELECT
    payload.user.id,
    payload.device.os
FROM raw_events
WHERE event_type = 'signup';
```

Practical guidance:

- Keep raw JSON for flexibility and debugging.
- Promote important JSON fields into typed columns.
- Do not expect arbitrary JSON exploration to be as fast as queries over typed columns.
- Avoid putting every important dimension inside a single opaque string column.

## 11. Materialized Views

Materialized views in ClickHouse are insert triggers. They transform data as it arrives and write into another table.

Raw table:

```sql
CREATE TABLE events_raw
(
    event_time DateTime,
    event_date Date DEFAULT toDate(event_time),
    user_id UInt64,
    event_type LowCardinality(String),
    amount Decimal(12, 2)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_type, event_date, user_id, event_time);
```

Aggregate target:

```sql
CREATE TABLE events_daily
(
    event_date Date,
    event_type LowCardinality(String),
    events SimpleAggregateFunction(sum, UInt64),
    revenue SimpleAggregateFunction(sum, Decimal(18, 2)),
    users AggregateFunction(uniq, UInt64)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_date, event_type);
```

Materialized view:

```sql
CREATE MATERIALIZED VIEW events_daily_mv
TO events_daily
AS
SELECT
    event_date,
    event_type,
    count() AS events,
    sum(amount) AS revenue,
    uniqState(user_id) AS users
FROM events_raw
GROUP BY
    event_date,
    event_type;
```

Query aggregate states:

```sql
SELECT
    event_date,
    event_type,
    sum(events) AS events,
    sum(revenue) AS revenue,
    uniqMerge(users) AS users
FROM events_daily
GROUP BY
    event_date,
    event_type
ORDER BY event_date;
```

Use materialized views to:

- Pre-aggregate expensive dashboard queries.
- Normalize incoming data.
- Fan out one raw stream into multiple query-optimized tables.
- Consume from Kafka into MergeTree tables.

Remember: a ClickHouse materialized view processes inserted blocks. It is updated automatically for new inserts into the source table, but it is not an always-current cached `SELECT`.

Important consequences:

- Existing historical rows are not automatically backfilled when the view is created.
- Source-table updates, deletes, and mutations are not replayed as incremental corrections into the target table.
- Dropping old source partitions does not automatically remove matching aggregate rows from the target table.
- `ReplacingMergeTree` deduplication or background merges in the source do not automatically recompute previous materialized-view output.

If source data changes after insertion, design an explicit correction path: backfill the target, rebuild the aggregate table, reinsert corrected facts, or use replacing/collapsing patterns deliberately.

## 12. Replacing, Summing, and Aggregating Engines

The `MergeTree` family has specialized engines.

**ReplacingMergeTree**

Stores multiple versions and keeps the latest during merges.

```sql
CREATE TABLE users_snapshot
(
    user_id UInt64,
    version UInt64,
    email String,
    plan LowCardinality(String),
    updated_at DateTime
)
ENGINE = ReplacingMergeTree(version)
ORDER BY user_id;
```

Use it for eventually deduplicated snapshots.

Important: duplicates may exist until background merges run. Use `FINAL` only when needed because it can be expensive:

```sql
SELECT *
FROM users_snapshot FINAL
WHERE user_id = 42;
```

**SummingMergeTree**

Automatically sums numeric columns with the same sorting key during merges. Useful for additive metrics.

**AggregatingMergeTree**

Stores aggregate states. Useful for pre-aggregated metrics with functions like `uniq`, `quantile`, or complex rollups.

This makes ClickHouse a strong metric aggregation backend for append-heavy measurements such as requests, bytes, errors, latency percentiles, product events, usage metering, and business KPIs. A common pattern is raw events into a `MergeTree` table, then materialized views into `SummingMergeTree` or `AggregatingMergeTree` rollup tables.

**CollapsingMergeTree / VersionedCollapsingMergeTree**

Advanced engines for event-sourced upsert/delete patterns. Use only when you understand the collapse semantics.

## 13. Updates and Deletes

ClickHouse supports mutations:

```sql
ALTER TABLE events
UPDATE event_type = 'purchase'
WHERE event_type = 'buy';

ALTER TABLE events
DELETE
WHERE event_date < today() - 365;
```

But mutations rewrite data parts asynchronously and can be expensive.

Prefer:

- Append-only event modeling.
- Replacing tables for eventually correct latest-state views.
- Partition drops for retention.
- Lightweight deletes only for targeted delete semantics where appropriate.
- Reingesting corrected data into a new table for large backfills.

Operational rule: frequent row-by-row updates are a schema smell in ClickHouse.

## 14. Joins

ClickHouse can join, but large joins need care.

```sql
SELECT
    e.event_date,
    u.plan,
    count() AS events
FROM events e
LEFT JOIN users_snapshot u ON e.user_id = u.user_id
WHERE e.event_date >= today() - 7
GROUP BY
    e.event_date,
    u.plan;
```

Guidance:

- Denormalize common dimensions into the fact table when possible.
- Keep dimension tables small or query-optimized.
- Use dictionaries for fast key-value lookups.
- Be aware of join algorithm, memory, and distributed join behavior.
- Do not blindly port normalized OLTP schemas into ClickHouse.

For analytics, denormalization is often the right engineering choice.

## 15. Dictionaries

Dictionaries are in-memory or cached lookup structures.

Use them for:

- User ID to country.
- SKU to category.
- IP range to location.
- Feature flag or account metadata.

Minimal example backed by a ClickHouse table:

```sql
CREATE TABLE user_plans
(
    user_id UInt64,
    plan String
)
ENGINE = MergeTree
ORDER BY user_id;

INSERT INTO user_plans VALUES
    (1, 'free'),
    (2, 'pro');

CREATE DICTIONARY user_plans_dict
(
    user_id UInt64,
    plan String
)
PRIMARY KEY user_id
SOURCE(CLICKHOUSE(TABLE 'user_plans'))
LAYOUT(HASHED())
LIFETIME(300);
```

Example query:

```sql
SELECT
    event_type,
    dictGetString('user_plans_dict', 'plan', user_id) AS plan,
    count()
FROM events
GROUP BY
    event_type,
    plan;
```

Think of the dictionary as a fast lookup cache, not the source of truth. The dictionary definition is persistent metadata, but the values are loaded or refreshed from the source according to its layout and `LIFETIME`. Source changes are not reflected synchronously unless you explicitly reload or configure behavior that fits that requirement.

Dictionaries can be backed by files, ClickHouse tables, HTTP endpoints, MySQL, PostgreSQL, Redis, and other sources depending on deployment.

## 16. Projections and Data-Skipping Indexes

`ORDER BY` is your first and most important performance tool. Projections and data-skipping indexes are secondary tools for specific query patterns that your main sort key does not cover well.

**Projections**

Projections are additional physical layouts stored inside the same table. Think of them as hidden, query-optimized copies of some table data. The optimizer can use a projection automatically when it matches the query.

Example base table:

```sql
CREATE TABLE events
(
    event_date Date,
    event_time DateTime,
    org_id UInt64,
    user_id UInt64,
    session_id String,
    event_type LowCardinality(String),
    amount Decimal(12, 2)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY (org_id, event_date, event_type, user_id);
```

Suppose most queries filter by `org_id` and date, but one important workflow looks up all events for a `session_id`. The main `ORDER BY` is not ideal for that. You can add a projection with a different sort order:

```sql
ALTER TABLE events
ADD PROJECTION by_session
(
    SELECT *
    ORDER BY (session_id, event_time)
);

ALTER TABLE events MATERIALIZE PROJECTION by_session;
```

Then a query like this may use the projection:

```sql
SELECT *
FROM events
WHERE session_id = 's-123'
ORDER BY event_time;
```

Projections can also store pre-aggregated layouts:

```sql
ALTER TABLE events
ADD PROJECTION daily_event_totals
(
    SELECT
        org_id,
        event_date,
        event_type,
        count() AS events,
        sum(amount) AS revenue
    GROUP BY
        org_id,
        event_date,
        event_type
);
```

Use projections when:

- You need another physical sort order for the same table.
- You want the optimizer to accelerate queries without changing query text.
- You can afford extra storage and extra work during inserts/merges.
- The alternate access pattern is important enough to maintain.

Materialized views are more explicit and flexible; projections are more transparent. If you need independent retention, different engines, custom backfills, or direct control over the aggregate table, use a materialized view instead.

Check whether a projection is used:

```sql
EXPLAIN
SELECT *
FROM events
WHERE session_id = 's-123';
```

**Data-skipping indexes**

Data-skipping indexes store extra metadata that can help ClickHouse skip granules when a predicate is selective. They are not B-tree indexes and do not make ClickHouse behave like an OLTP database.

Example bloom filter for string equality:

```sql
ALTER TABLE events
ADD INDEX idx_session_id session_id TYPE bloom_filter GRANULARITY 4;

ALTER TABLE events MATERIALIZE INDEX idx_session_id;
```

This can help queries like:

```sql
SELECT *
FROM events
WHERE session_id = 's-123';
```

Example min-max index for range filters:

```sql
ALTER TABLE events
ADD INDEX idx_amount amount TYPE minmax GRANULARITY 4;
```

This can help if values are clustered enough that ClickHouse can skip ranges:

```sql
SELECT *
FROM events
WHERE amount > 1000;
```

Use skipping indexes carefully:

- They help when predicates are selective and data distribution allows skipping.
- They do not replace a good `ORDER BY`.
- Bloom filters can help equality lookups on strings.
- Min-max indexes help range-prunable values.
- Token or n-gram bloom filters can help some text search patterns.
- They add storage and insert/merge overhead.
- Test with real query patterns and `EXPLAIN`.

Inspect index usage:

```sql
EXPLAIN indexes = 1
SELECT *
FROM events
WHERE session_id = 's-123';
```

Decision rule:

```text
Dominant query path?        Design ORDER BY for it.
Alternate sort order?       Consider a projection.
Precomputed rollup table?    Consider a materialized view.
Selective extra predicate?   Consider a skipping index.
Point lookup/update system?  Use an OLTP database instead.
```

## 17. Distributed ClickHouse

ClickHouse can run as one node or a cluster.

Core concepts:

- **Shard**: owns a subset of data.
- **Replica**: copy of a shard for availability and read scaling.
- **ReplicatedMergeTree**: table engine for replicated local tables.
- **Distributed table**: logical table that routes queries and inserts across shards.
- **Keeper**: ClickHouse's coordination service, used for replication metadata.

Typical self-managed pattern:

```sql
-- Local table exists on every shard/replica.
CREATE TABLE events_local ON CLUSTER my_cluster
(
    event_date Date,
    event_time DateTime,
    user_id UInt64,
    event_type LowCardinality(String)
)
ENGINE = ReplicatedMergeTree(
    '/clickhouse/tables/{shard}/{database}/{table}',
    '{replica}'
)
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_date, event_type, user_id);

-- Distributed table queries all shards.
CREATE TABLE events ON CLUSTER my_cluster
AS events_local
-- Last argument is the sharding key used to route inserts.
ENGINE = Distributed(my_cluster, default, events_local, intHash64(user_id));
```

`ON CLUSTER` runs the DDL across the configured cluster. The `{shard}` and `{replica}` values come from server macros and identify each replica's path in Keeper. Some installations define default replicated-engine arguments, in which case `ENGINE = ReplicatedMergeTree` can be enough.

In ClickHouse Cloud, replication and data distribution are managed for you. Create ordinary `MergeTree` tables instead of hand-writing replicated local tables and `Distributed` tables.

Distributed design questions:

- What is the sharding key? Pick a key that spreads data evenly but keeps related rows together for common queries. `intHash64(user_id)` is often better than raw `user_id` because it avoids skew from patterned IDs.
- Can common queries be answered shard-locally? Best case: filters include the sharding key or another condition that lets ClickHouse skip unused shards. Worst case: every query fans out to every shard and merges large intermediate results.
- Are joins local or cross-shard? Local joins are simpler and faster when joined rows are co-located by the same sharding key. Cross-shard joins can be expensive because data may need to move or be duplicated.
- Are inserts routed consistently? If inserting through a `Distributed` table, the sharding key decides the destination shard. If inserting directly into local tables, your ingestion layer must apply the same routing rule.
- How will replication lag, retries, and deduplication be handled? Replication is asynchronous, retries can duplicate blocks unless deduplication settings and insert patterns are correct, and reads may see different replica states during lag.
- Do you really need sharding? Many workloads are simpler on one large replicated shard. Add shards when one shard cannot handle the data volume, ingest rate, query concurrency, or retention target.

For small to medium workloads, a single large node is often simpler and surprisingly capable.

## 18. Replication and Consistency

ClickHouse is designed for high-throughput analytics, not strict serializable OLTP consistency.

Know these realities:

- Inserts are atomic per table and inserted block. Large inserts can be split into multiple blocks, so do not treat every `INSERT` statement as a full transaction.
- Replication, background merges, deduplication, and replacing/collapsing behavior are asynchronous or merge-time processes.
- `insert_quorum` can require acknowledgement from multiple replicas, and `select_sequential_consistency` can improve cross-replica read-after-write behavior, but they are not strict serializable OLTP transactions.
- Read-your-own-write is reliable when reading from the same replica or session. Through load-balanced or cross-replica reads, you may need sequential consistency, explicit replica sync, or tolerance for lag.
- During replica lag, two dashboards can briefly disagree if they read from different replicas.

Design analytics systems to tolerate eventual consistency where possible.

## 19. TTL and Retention

TTL rules can delete or move data automatically.

```sql
CREATE TABLE events
(
    event_date Date,
    event_time DateTime,
    user_id UInt64,
    event_type LowCardinality(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_date, event_type, user_id)
TTL event_date + INTERVAL 180 DAY DELETE;
```

TTL can also move data to another disk or volume if storage policies are configured.

TTL is enforced by background merges, so it is not an immediate delete guarantee. Expired rows disappear as parts are merged or TTL merges run. That is usually fine for retention, but it is not the right tool for request-path deletes that must disappear instantly.

Use TTL for:

- Gradually deleting old rows.
- Moving colder data to cheaper disks or object storage.
- Rolling up older data if your table design supports it.

For large time-based retention, partition drops are often simpler and more predictable:

```sql
ALTER TABLE events DROP PARTITION 202511;
```

Partition drops remove whole partitions quickly. TTL handles row-level retention rules more flexibly, but it depends on background work.

## 20. Performance Workflow

When a query is slow, do this in order.

**Check the query shape**

```sql
EXPLAIN indexes = 1
SELECT ...
```

Look for:

- Whether primary key conditions are used.
- How many parts and granules are read.
- Whether filters are applied early.
- Whether unnecessary columns are read.

The goal is to understand how much data ClickHouse had to touch. A slow query that reads a tiny number of granules may need CPU or aggregation tuning; a slow query that reads most of the table usually needs a better filter, sort key, projection, or rollup.

**Inspect system tables**

```sql
SELECT *
FROM system.query_log
WHERE event_time >= now() - INTERVAL 10 minute
ORDER BY event_time DESC
LIMIT 20;
```

Useful system tables:

- `system.query_log`
- `system.parts`
- `system.merges`
- `system.mutations`
- `system.replicas`
- `system.disks`
- `system.tables`
- `system.columns`

**Common fixes**

- Add time filters.
- Select only needed columns.
- Improve `ORDER BY`.
- Pre-aggregate with a materialized view.
- Denormalize hot dimensions.
- Avoid `FINAL` on large tables.
- Avoid exact distinct counts when approximation is acceptable.
- Reduce tiny parts by batching inserts.
- Add projections or skipping indexes only after measuring.

Change one thing at a time and remeasure. ClickHouse performance tuning is often about moving less data, not adding more knobs.

## 21. Operational Checks

Monitor:

- Query latency and memory.
- Insert latency and failures.
- Number of active parts per table and partition.
- Background merge backlog.
- Disk space and disk IO.
- Replication queue length and lag.
- Mutation backlog.
- Keeper health in replicated clusters.
- CPU saturation.
- Network usage for distributed queries.

Red flags:

- Too many tiny parts.
- Long-running mutations.
- Frequent `FINAL` on huge tables.
- Queries scanning more rows than expected.
- Unbounded `GROUP BY` cardinality.
- Disk nearly full.
- Replication queues growing.
- Distributed queries pulling large intermediate results to one node.

## 22. Security Basics

Use:

- Named users with scoped permissions.
- TLS for client/server and inter-server communication.
- Network restrictions around native and HTTP ports.
- Quotas and limits for untrusted or customer-facing workloads.
- Row policies or separate tables/databases for tenant isolation if needed.
- Secrets management for credentials.

Example user conceptually:

```sql
CREATE USER analyst IDENTIFIED WITH sha256_password BY 'use-a-real-secret';
GRANT SELECT ON analytics.* TO analyst;
```

Practical defaults:

- Do not expose ClickHouse directly to the public internet.
- Give applications service users with only the databases, tables, and commands they need.
- Put limits on memory, query duration, result size, and concurrent queries for shared environments.
- Treat multi-tenant isolation as a product requirement, not just a SQL filter convention.

## 23. Client Interfaces

Common ways to talk to ClickHouse:

- Native TCP protocol.
- HTTP interface.
- `clickhouse-client`.
- JDBC/ODBC.
- Language clients for Go, Java, Python, Rust, Node.js, and others.
- BI tools like Grafana, Superset, Tableau, Metabase, and Looker-style systems.

Use the native protocol when you want efficient long-lived application connections and driver features. Use HTTP when operational simplicity, shell access, proxies, or simple ingestion endpoints matter more.

For bulk ingest, prefer formats such as `JSONEachRow`, `CSVWithNames`, `Parquet`, or native client formats over row-by-row parameterized inserts. Match the format to the producer: applications often emit JSON lines, data lakes often use Parquet, and ad hoc imports often start as CSV.

HTTP example:

```bash
curl 'http://localhost:8123/' \
  --data-binary 'SELECT count() FROM events'
```

File import example:

```bash
clickhouse-client \
  --query "INSERT INTO events FORMAT CSVWithNames" \
  < events.csv
```

## 24. Schema Design Example

Suppose you are building product analytics.

Start with a raw fact table:

```sql
CREATE TABLE product_events
(
    org_id UInt64,
    event_date Date,
    event_time DateTime64(3),
    event_id UUID,
    user_id UInt64,
    session_id String,
    event_type LowCardinality(String),
    platform LowCardinality(String),
    country FixedString(2),
    page String,
    referrer String,
    properties JSON,
    ingested_at DateTime DEFAULT now()
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY (org_id, event_date, event_type, user_id, event_time);
```

Why this works:

- `org_id` first because most customer-facing analytics queries are tenant-scoped.
- `event_date` early because nearly every query has a time window.
- `event_type` early because dashboards commonly filter by event.
- `user_id` and `event_time` support user/event drilldowns.
- Common dimensions are typed columns.
- Flexible details remain in `properties`.

Add a daily rollup:

```sql
CREATE TABLE product_events_daily
(
    org_id UInt64,
    event_date Date,
    event_type LowCardinality(String),
    platform LowCardinality(String),
    events SimpleAggregateFunction(sum, UInt64),
    users AggregateFunction(uniq, UInt64)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY (org_id, event_date, event_type, platform);
```

```sql
CREATE MATERIALIZED VIEW product_events_daily_mv
TO product_events_daily
AS
SELECT
    org_id,
    event_date,
    event_type,
    platform,
    count() AS events,
    uniqState(user_id) AS users
FROM product_events
GROUP BY
    org_id,
    event_date,
    event_type,
    platform;
```

Dashboard query:

```sql
SELECT
    event_date,
    event_type,
    platform,
    sum(events) AS events,
    uniqMerge(users) AS users
FROM product_events_daily
WHERE
    org_id = 123
    AND event_date >= today() - 30
GROUP BY
    event_date,
    event_type,
    platform
ORDER BY
    event_date,
    events DESC;
```

## 25. Migration From PostgreSQL Thinking

PostgreSQL mindset:

- Normalize entities.
- Update rows in place.
- Use B-tree indexes for many access paths.
- Enforce constraints at write time.
- Query current state transactionally.

ClickHouse mindset:

- Store analytical facts.
- Append data.
- Sort physically for dominant query paths.
- Precompute expensive aggregates.
- Denormalize dimensions.
- Use eventual correction patterns.
- Optimize for scans, grouping, and compression.

The biggest mistake is treating ClickHouse like "PostgreSQL but faster for everything."

## 26. Common Pitfalls

**Using the wrong sort key**

If queries filter by `org_id` and `event_date`, but your table is ordered by `(event_id)`, you will scan far more data.

**Too many tiny inserts**

This creates too many parts and stresses merges. Batch inserts.

**Over-partitioning**

Partitioning by user, session, UUID, or high-cardinality tenant IDs can create an operational mess.

**Using `FINAL` everywhere**

`FINAL` forces merge-like behavior at query time. It can be necessary but expensive.

**Relying on mutations for normal writes**

Frequent updates/deletes are not ClickHouse's happy path.

**Exact distinct by default**

`uniqExact` can be expensive. Use approximate `uniq` when business requirements allow.

**Unbounded high-cardinality grouping**

`GROUP BY user_id` across billions of rows can require lots of memory.

**Putting everything in JSON**

You lose type benefits, compression opportunities, and skipping power.

**Ignoring system tables**

ClickHouse exposes a lot of operational truth. Use it.

## 27. Practical Checklist

If you only remember one page, remember this:

- ClickHouse is for analytical workloads, not OLTP.
- Use `MergeTree` unless you know why you need another engine.
- `ORDER BY` is physical layout, not uniqueness.
- Design `ORDER BY` around common filters, especially tenant and time.
- Partition by coarse time windows for retention and pruning.
- Batch inserts.
- Keep hot dimensions in typed columns.
- Use `LowCardinality(String)` for repeated strings.
- Use materialized views for rollups and ingestion transforms.
- Avoid frequent updates and deletes.
- Do not overuse `FINAL`.
- Denormalize when it makes queries simpler and faster.
- Use dictionaries for fast dimension lookups.
- Inspect `system.query_log`, `system.parts`, `system.merges`, and `system.mutations`.
- Test real queries with realistic data volumes.
- Watch part counts, merge backlog, memory, disk, and replication lag.

## 28. Useful Query Snippets

Find large active parts:

```sql
SELECT
    database,
    table,
    partition,
    count() AS parts,
    formatReadableSize(sum(bytes_on_disk)) AS size
FROM system.parts
WHERE active
GROUP BY
    database,
    table,
    partition
ORDER BY sum(bytes_on_disk) DESC
LIMIT 20;
```

Recent slow queries:

```sql
SELECT
    event_time,
    query_duration_ms,
    read_rows,
    formatReadableSize(read_bytes) AS read_size,
    memory_usage,
    query
FROM system.query_log
WHERE
    type = 'QueryFinish'
    AND event_time >= now() - INTERVAL 1 hour
ORDER BY query_duration_ms DESC
LIMIT 20;
```

Current merges:

```sql
SELECT
    database,
    table,
    elapsed,
    progress,
    num_parts,
    formatReadableSize(total_size_bytes_compressed) AS compressed_size
FROM system.merges
ORDER BY elapsed DESC;
```

Pending mutations:

```sql
SELECT
    database,
    table,
    mutation_id,
    command,
    create_time,
    is_done,
    latest_fail_reason
FROM system.mutations
WHERE NOT is_done
ORDER BY create_time;
```

Explain index usage:

```sql
EXPLAIN indexes = 1
SELECT
    event_type,
    count()
FROM events
WHERE
    event_date >= today() - 7
    AND event_type = 'purchase'
GROUP BY event_type;
```

## 29. What To Learn Next

After this lesson, go deeper on:

- MergeTree internals: parts, marks, granules, merges.
- `ORDER BY` design with real workload benchmarks.
- Materialized view backfills and aggregate state functions.
- Distributed query execution.
- Replication and Keeper operations.
- Query memory limits and spill behavior.
- Projections versus rollup tables.
- Backup, restore, and disaster recovery.
- Security and multi-tenant isolation.

## Final Mental Model

ClickHouse is a high-throughput analytical engine. Feed it large batches of mostly immutable facts, sort those facts by the way you query them, compress them into columns, pre-aggregate when dashboards need speed, and monitor the background machinery that keeps parts merged and replicas healthy.

If your schema respects that model, ClickHouse feels extremely fast. If your schema fights it, ClickHouse will still run the query, but it may do a huge amount of unnecessary work.
