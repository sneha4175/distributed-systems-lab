# Distributed Systems Lab

Coursework from **COMP 6231 — Distributed Systems Design** (Concordia University, Fall 2024),
cleaned up and extended beyond the original assignment requirements.

Two self-contained pieces:

| Folder | What it is | Stack |
| --- | --- | --- |
| [`a1-tcp-file-server/`](a1-tcp-file-server/) | A multithreaded TCP file server and interactive client with a custom application-layer message-framing protocol and nine remote file commands. | Python 3 standard library only |
| [`a4-pyspark-analytics/`](a4-pyspark-analytics/) | Batch analytics over a US flights dataset: a MapReduce-style job on the RDD API plus four queries on the DataFrame API. | PySpark |

Both pieces are individual work. A third assignment (A3 — an MPI + Docker task) was a
two-person pairing with Siya Patel; its source is not included here, so this repository
focuses on the two solo pieces.

## A1 — TCP file server

A server that accepts many clients concurrently (one thread per connection) and a client
that gives you a shell-like prompt for operating on files that live on the server.

**Why it is interesting.** TCP is a *byte stream* — it has no notion of where one
message ends and the next begins. The server and client therefore agree on a per-connection
random **EOF token** (e.g. `<N48X9uPe>`) and treat everything up to that token as one
message. Because a single `recv()` can return the tail of one message glued to the head of
the next, the receive routine keeps a **residual buffer** (`last_chunk`) so no bytes are lost
between calls. This is a small, honest reimplementation of the framing problem every network
protocol has to solve.

**Commands:** `cd`, `mkdir`, `rm`, `ul` (upload), `dl` (download), `wordcount`, `wordsort`,
`search`, `split`, plus `exit`.

See [`a1-tcp-file-server/README.md`](a1-tcp-file-server/README.md) to run it, containerize the
server, and run the integration test.

## A4 — PySpark analytics

- **Problem 1 (RDD / MapReduce):** given one-row-per-flight records (`date, airline, origin`),
  find every pair of airlines that operated out of the same origin airport on the same day and
  count how often each pair co-occurs, sorted by frequency. Implemented with
  `map` → `groupByKey` → `flatMapValues` → `reduceByKey` → `sortBy`.
- **Problem 2 (DataFrame / Spark SQL):** four analytical queries over the full flights CSV
  (most-cancelled airline, diverted-flight counts, average airtime on a route, unique dates with
  missing departure times).

The dataset is large and is **not** committed. See
[`a4-pyspark-analytics/DATA.md`](a4-pyspark-analytics/DATA.md) for the schema, a sample, and how
to obtain it.

## What was added after the course

The assignment code is preserved as submitted; the surrounding tooling is new:

- this `README` and per-folder READMEs explaining the design and trade-offs;
- `requirements.txt` for the PySpark job (A1 needs no third-party packages);
- a `run_server.sh` launcher and a `Dockerfile` for the file server;
- an end-to-end integration test (`a1-tcp-file-server/test_file_server.py`) that boots the real
  server and drives it with the real client over loopback.

No benchmarks or performance numbers are claimed — this is coursework, not a product.

## License

[MIT](LICENSE).
