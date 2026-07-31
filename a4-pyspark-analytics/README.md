# A4 — PySpark Analytics

Batch analytics over a 2021 US flights dataset, showing the same engine (Spark) approached two
ways: the low-level **RDD** API with an explicit MapReduce pipeline, and the high-level
**DataFrame** API with declarative queries.

## Problem 1 — Co-occurring airline pairs (RDD / MapReduce)

Given one flight per line (`date, airline, origin`), find every pair of airlines that flew out
of the same origin on the same day, and count how often each pair co-occurs — sorted by count
descending, then alphabetically.

Pipeline (`co_occurring_airline_pairs_by_origin`):

```
map          line            -> ((date, origin), airline)
groupByKey                   -> ((date, origin), [airlines])
flatMapValues generate_pairs -> ((date, origin), (airlineA, airlineB))   # unique sorted pairs
map / reduceByKey            -> ((airlineA, airlineB), count)
sortBy                       -> sorted by (-count, pair)
```

The key idea is classic MapReduce: emit a `(pair, 1)` for every co-occurrence, then
`reduceByKey` to sum. `combinations(..., 2)` over the *set* of airlines avoids self-pairs and
duplicates.

## Problem 2 — Flight queries (DataFrame / Spark SQL)

Four declarative queries over the full CSV, letting Spark's optimizer handle execution:

| Function | Question |
| --- | --- |
| `air_flights_most_canceled_flights` | which airline had the most cancellations in the target month |
| `air_flights_diverted_flights` | how many flights were diverted in a date window |
| `air_flights_avg_airtime` | average airtime on a specific city-pair route |
| `air_flights_missing_departure_time` | count of unique dates with a missing `DepTime` |

## RDD vs DataFrame — the trade-off

- **RDD** gives you full control over the transformation graph and arbitrary Python logic
  (here, generating combinations), but you hand-write the shuffle steps and get no query
  optimization.
- **DataFrame** is columnar and declarative; the Catalyst optimizer and predicate pushdown make
  it faster and terser for tabular filters/aggregations — at the cost of expressing everything
  in Spark SQL / column expressions.

Rule of thumb: reach for DataFrames for tabular analytics; drop to RDDs only when the logic
doesn't fit relational operators.

## Run it

```bash
pip install -r ../requirements.txt        # pyspark, python-dotenv
python3 analytics.py
```

Data files are not committed — see [`DATA.md`](DATA.md) for the schema, the bundled sample, and
how to obtain the full dataset. Input paths are configurable via `AIRLINE_TXT_FILE`,
`AIRLINE_CSV_FILE`, and `SPARK_CONTEXT` (env vars, or a `.env` file).
