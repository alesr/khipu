# Cookbook

Run the system and validate each design decision with the queries below. Each section maps to one requirement from the assignment brief.

Note: gRPC reflection is intentionally disabled — use `metricgen` to generate OTLP traffic.

## 1. Run the system

You need Docker running. Use two terminals.

**Terminal A** — start ClickHouse and the ingest server:

```bash
make db-up
make run
```

**Terminal B** — generate OTLP traffic (6 services, 250 ms interval gives a good data volume quickly):

```bash
GEN_INTERVAL=500ms GEN_SERVICES=6 make metricgen
```

Let it run for ~60 seconds, then run the queries below in the ClickHouse UI:

- URL: `http://localhost:8123/`
- User: `default` / Password: `dev`

Clean up when done:

```bash
make db-down
```

---

## 2. Design validation

### A. Metadata normalization — storage efficiency

**Claim**: heavy descriptive metadata (resource attributes, scope, metric name) is stored once per series in `metric_series`. Datapoint tables hold `SeriesID` + timestamps + value + the datapoint-level `Attributes` map (inline, for bloom-filter-accelerated filtering without a JOIN).

```sql
-- metric_series rows should be O(tens); gauge/sum rows O(thousands+)
SELECT table_name, rows
FROM (
    SELECT 'metric_series'      AS table_name, count() AS rows FROM metric_series
    UNION ALL
    SELECT 'otel_metrics_gauge' AS table_name, count() AS rows FROM otel_metrics_gauge
    UNION ALL
    SELECT 'otel_metrics_sum'   AS table_name, count() AS rows FROM otel_metrics_sum
)
ORDER BY table_name;
```

`metric_series` uses `ReplacingMergeTree(LastSeenAt)` — the same series is deduplicated on `SeriesID`, keeping only the most recent metadata row:

```sql
SELECT
    SeriesID,
    ServiceName,
    MetricName,
    ResourceAttributes,
    Attributes,
    LastSeenAt
FROM metric_series
ORDER BY LastSeenAt DESC
LIMIT 10;
```

---

### B. Hash-based table reference — SeriesID integrity

**Claim**: `SeriesID` is a deterministic `UInt128` hash of the full series identity (resource attributes + scope + metric name + datapoint attributes). Every datapoint row references a valid series — no coordination or sequence generator needed.

```sql
-- resolved must equal total; any gap indicates a reference bug
SELECT
    countIf(dictGet('metric_series_dict', 'MetricName', SeriesID) != '') AS resolved,
    count() AS total
FROM otel_metrics_gauge
WHERE TimeUnix >= now() - INTERVAL 5 MINUTE;
```

```sql
SELECT
    countIf(dictGet('metric_series_dict', 'MetricName', SeriesID) != '') AS resolved,
    count() AS total
FROM otel_metrics_sum
WHERE TimeUnix >= now() - INTERVAL 5 MINUTE;
```

---

### C. Time-range primary index — no full table scans

**Claim**: datapoint tables are ordered by `(toStartOfHour(TimeUnix), SeriesID, TimeUnix)`. A time-range filter skips all granules outside the window — the scan cost grows with the queried range, not the total table size.

The `EXPLAIN indexes = 1` output shows `Granules: X/Y` — X granules read out of Y total. Run with a short range and then a longer one to see X scale while Y stays fixed:

```sql
EXPLAIN indexes = 1
SELECT count()
FROM otel_metrics_gauge
WHERE TimeUnix >= now() - INTERVAL 5 MINUTE;
```

```sql
EXPLAIN indexes = 1
SELECT count()
FROM otel_metrics_gauge
WHERE TimeUnix >= now() - INTERVAL 1 HOUR;
```

---

### D. JOIN-free enrichment via dictionary

**Claim**: scalar metadata (`ServiceName`, `MetricName`) is resolved at query time via `metric_series_dict` — an in-memory ClickHouse dictionary backed by `metric_series`. Lookup is O(1); no JOIN, no extra I/O.

CPU trend per service from raw gauge data:

```sql
SELECT
    toStartOfMinute(TimeUnix) AS ts,
    dictGet('metric_series_dict', 'ServiceName', SeriesID) AS service,
    avg(Value) AS cpu_avg
FROM otel_metrics_gauge
WHERE TimeUnix >= now() - INTERVAL 15 MINUTE
  AND dictGet('metric_series_dict', 'MetricName', SeriesID) = 'cpu.usage'
GROUP BY ts, service
ORDER BY ts, service;
```

Same query using the **minute rollup table** `otel_metrics_gauge_1m` (pre-aggregated by `otel_metrics_gauge_1m_mv`). Fewer rows to scan at scale:

```sql
SELECT
    bucket AS ts,
    dictGet('metric_series_dict', 'ServiceName', SeriesID) AS service,
    sum(ValueSum) / sum(ValueCount) AS cpu_avg
FROM otel_metrics_gauge_1m
WHERE bucket >= now() - INTERVAL 15 MINUTE
  AND dictGet('metric_series_dict', 'MetricName', SeriesID) = 'cpu.usage'
GROUP BY ts, service
ORDER BY ts, service;
```

HTTP request volume per service (sum metric, same dictionary pattern):

```sql
SELECT
    toStartOfMinute(TimeUnix) AS ts,
    dictGet('metric_series_dict', 'ServiceName', SeriesID) AS service,
    sum(Value) AS http_requests
FROM otel_metrics_sum
WHERE TimeUnix >= now() - INTERVAL 15 MINUTE
  AND dictGet('metric_series_dict', 'MetricName', SeriesID) = 'http.requests.total'
GROUP BY ts, service
ORDER BY ts, service;
```

---

### E. Attribute-level queries — inline, no JOIN

**Claim**: datapoint attributes (`Attributes Map(String,String)`) are stored directly on the gauge and sum rows with bloom filter indexes. No JOIN or extra lookup needed — filter and group inline.

HTTP traffic by method and status class:

```sql
SELECT
    toStartOfMinute(TimeUnix) AS ts,
    dictGet('metric_series_dict', 'ServiceName', SeriesID) AS service,
    Attributes['http.method'] AS method,
    multiIf(
        Attributes['http.status_code'] IN ('200', '201'), '2xx',
        Attributes['http.status_code'] IN ('400', '404'), '4xx',
        Attributes['http.status_code'] = '500',          '5xx',
        'other'
    ) AS status_class,
    sum(Value) AS requests
FROM otel_metrics_sum
WHERE TimeUnix >= now() - INTERVAL 15 MINUTE
  AND dictGet('metric_series_dict', 'MetricName', SeriesID) = 'http.requests.total'
GROUP BY ts, service, method, status_class
ORDER BY ts, service;
```

Error breakdown by type:

```sql
SELECT
    dictGet('metric_series_dict', 'ServiceName', SeriesID) AS service,
    Attributes['error.type'] AS error_type,
    sum(Value) AS total_errors
FROM otel_metrics_sum
WHERE TimeUnix >= now() - INTERVAL 15 MINUTE
  AND dictGet('metric_series_dict', 'MetricName', SeriesID) = 'errors.total'
GROUP BY service, error_type
ORDER BY total_errors DESC;
```

Error rate — single scan over `otel_metrics_sum` using `sumIf`, no JOIN:

```sql
SELECT
    service,
    round(errors / requests * 100, 2) AS error_pct
FROM (
    SELECT
        dictGet('metric_series_dict', 'ServiceName', SeriesID) AS service,
        sumIf(Value, dictGet('metric_series_dict', 'MetricName', SeriesID) = 'http.requests.total') AS requests,
        sumIf(Value, dictGet('metric_series_dict', 'MetricName', SeriesID) = 'errors.total')        AS errors
    FROM otel_metrics_sum
    WHERE TimeUnix >= now() - INTERVAL 15 MINUTE
    GROUP BY service
)
ORDER BY error_pct DESC;
```

---

### F. Series cardinality and churn

**Claim**: metric cardinality is low (few distinct series per metric name). `LastSeenAt` tracks series lifecycle — when resource attributes change (new pods, new hosts), new series are created and old ones become stale. The dictionary auto-refreshes every 30–60 seconds so new series are queryable without restart.

```sql
-- Expect O(tens) series per metric, not O(millions)
SELECT
    MetricName,
    count() AS series_count
FROM metric_series
GROUP BY MetricName
ORDER BY series_count DESC;
```

```sql
-- Series lifecycle: active series have recent LastSeenAt; stale ones (resource churn)
-- remain in the metadata table but stop producing datapoints
SELECT
    ServiceName,
    MetricName,
    Attributes,
    LastSeenAt
FROM metric_series
ORDER BY LastSeenAt DESC
LIMIT 20;
```

---

## 3. What this demonstrates

| Requirement | Implementation |
|---|---|
| Table reference | `SeriesID` — deterministic `UInt128` hash, no coordination needed |
| Efficient metadata storage | `metric_series` with `ReplacingMergeTree(LastSeenAt)`; in-memory dictionary for O(1) lookup |
| No full table scans | Datapoint tables ordered by `(toStartOfHour(TimeUnix), SeriesID, TimeUnix)`; all queries carry a time filter |
| Time-frame as primary filter | Every query above uses only a time window — no other mandatory dimension |
| Series churn | `LastSeenAt` tracks active series; dictionary refreshes automatically |
| High throughput | `async_insert` with server-side coalescing; in-process series cache avoids redundant metadata writes; pre-aggregated rollup tables reduce query-time scan cost |
