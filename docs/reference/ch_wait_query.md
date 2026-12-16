# Wait for the end of a ClickHouse query

Returns when no query with the provided `query_id` is running in
ClickHouse for the user of the connection. It is intended to be called
after a query sent with a `query_id` (see
[dbSendQuery()](https://patzaw.github.io/neo2R/reference/ClickHouseHTTPConnection-class.md))
failed on the client side (e.g. timeout, connection lost): in such a
case ClickHouse may keep running the query, and the state of the
database should not be examined or modified before the query has ended.

## Usage

``` r
ch_wait_query(conn, query_id, max_wait = 7 * 24 * 3600)
```

## Arguments

- conn:

  a ClickHouseHTTPConnection object created with
  [`dbConnect()`](https://patzaw.github.io/neo2R/reference/ClickHouseHTTPDriver-class.md)

- query_id:

  a single character value: the identifier of the query to wait for

- max_wait:

  the maximum time to wait in seconds (default: `7 * 24 * 3600`, 7
  days). If the query is still running after this time, an error is
  raised (ClickHouse error code 216:
  `QUERY_WITH_SAME_ID_IS_ALREADY_RUNNING`).

## Value

`invisible(TRUE)` when no query with this identifier is running anymore.
An error is raised otherwise.

## Details

The function sends a trivial query (`SELECT 1`) with the same `query_id`
and the ClickHouse settings `replace_running_query = 1` and
`replace_running_query_max_wait_ms`. ClickHouse then runs this new query
only when the former one is gone:

- **ClickHouse is asked to cancel the running query**, but the query may
  also finish normally instead. Therefore, the function tells nothing
  about the outcome of the query: **the caller has to check what was
  actually written** (e.g. by counting the rows of the table).

- If no query with this identifier is running, or if the identifier was
  never used, the function returns immediately.

- The mechanism does not require any privilege on system tables, but it
  only applies to the queries of the user of the connection, and this
  user must be allowed to change settings (it is not the case with
  `readonly = 1`).

The request is sent outside the session of the connection (a session
runs one query at a time, and the query to wait for may be running in
it), and curl is configured not to abort it when it stays silent for a
long time: the `low_speed_time` and `low_speed_limit` curl options of
the connection are ignored. The other `curl_options` of the connection
apply: for example, a `timeout` set at the connection level also limits
the wait.

## See also

[dbSendQuery()](https://patzaw.github.io/neo2R/reference/ClickHouseHTTPConnection-class.md)

## Examples

``` r
if (FALSE) {
  library(DBI)
  con <- dbConnect(
    ClickHouseHTTP::ClickHouseHTTP(),
    host = "localhost",
    port = 8123
  )

  ## Insert a large file with a known query identifier ----

  qid <- paste0(
    "insert-",
    format(Sys.time(), "%Y%m%d%H%M%S"),
    "-",
    paste(sample(letters, 10), collapse = "")
  )
  res <- try(dbSendQuery(
    con,
    "INSERT INTO db.tbl FORMAT Parquet",
    file = "big_file.parquet",
    query_id = qid
  ))

  ## Recover from a failure on the client side ----

  if (inherits(res, "try-error")) {
    ## The insert may still be running in ClickHouse: wait for its end
    ClickHouseHTTP::ch_wait_query(con, qid)
    ## Now the table does not change anymore: check what was written
    dbGetQuery(con, "SELECT count() AS n FROM db.tbl")
  }
}
```
