## Distributed Client-side map-reduce

Using volunteer browser resources to do medium-data queries. Volunteer browsers can provide their network and compute and the results are merged locally. Good for doing some SQL queries for datasets that don't quite fit on your local computer but which can be filtered down to a more tractable subset.

The key idea is that a researcher could use a few folks browser tabs to pull data down and filter/merge/reduce it. Kinda like a local-first map-reduce.

### Supports

- Arbitrary DuckDB-based SQL queries on Parquet datasets
- Pulling Parquet files down (on volunteer compute) and streaming the SQL 
- Arbitrary numbers of workers to join the worker pool


### Limitations

- This is currently a single-table only, so mostly it's for filtering and commutative operations (like max, sum etc). Joins are currently not supported
- This requires the data being worked with to be publically available, parquet data. 
- The data needs to be pulled from a source that supports chunked downloads and CORS (S3 is a good use-case).

### Actual support, motivation

This is mostly a toy project I built for a weekend hack. While I like the idea of being able to use browser tab resources to support volunteer and low-cost compute, it's not clear there's any real use-case for this, and consequently I've not tried particularly hard to ensure it's 100% correct, but it seems to work. but it uses the excellent WASM-duckDB. 

### Locally hosting: Getting started

1. Host the client-side static assets someplace
2. Run the Go backend with `go run .`
