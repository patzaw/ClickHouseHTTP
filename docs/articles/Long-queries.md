# Managing long queries with ClickHouseHTTP

This document explains how to run queries that take a long time in
ClickHouse, typically the insertion of a large file, and how to recover
safely when such a query fails in R. The features described here are
available from version 1.2.0 of the package.

## The problem

Two facts make long queries delicate through the HTTP interface.

1.  **ClickHouse stays silent until a query is finished.** Nothing is
    sent back to the client while an `INSERT` is running. By default,
    the *curl* R package aborts a request when less than 1 byte per
    second is transferred during 600 seconds. A query that takes more
    than 10 minutes therefore fails in R with this error:

        Failed to perform HTTP request.
        Caused by error in `curl::curl_fetch_memory()`:
        ! Timeout was reached [...]:
        Operation too slow. Less than 1 bytes/sec transferred the last 600 seconds

2.  **An error in R does not mean that the query stopped in
    ClickHouse.** When the client gives up (timeout, lost connection,
    interrupted R session), ClickHouse generally keeps running an
    `INSERT` until its end. The rows become visible *after* the error
    was raised in R. Reacting to the error by emptying the table and
    inserting the data again can therefore produce duplicated rows.

The first point is addressed by curl options, the second one by giving
an identifier to the query and waiting for its end with
[`ch_wait_query()`](https://patzaw.github.io/neo2R/reference/ch_wait_query.md).

The examples below rely on the following connection.

``` r

library(DBI)
library(ClickHouseHTTP)
con <- dbConnect(
  ClickHouseHTTP(),
  host = "localhost",
  port = 8123
)
```

## Avoiding the abort of silent queries

### Queries sending a file

Nothing has to be done when a file is sent along with the query: with
the `file` parameter of
[`dbSendQuery()`](https://dbi.r-dbi.org/reference/dbSendQuery.html),
with
[`dbAppendTable()`](https://dbi.r-dbi.org/reference/dbAppendTable.html)
or with
[`dbWriteTable()`](https://dbi.r-dbi.org/reference/dbWriteTable.html).

``` r

dbSendQuery(
  con,
  "INSERT INTO db.tbl FORMAT Parquet",
  file = "big_file.parquet"
)
```

For these queries, the driver sets the following curl options:

| Option            | Value | Effect                                      |
|-------------------|-------|---------------------------------------------|
| `low_speed_time`  | 0     | No abort of a silent request                |
| `low_speed_limit` | 0     | No abort of a silent request                |
| `tcp_keepalive`   | 1     | Probes are sent on an idle connection       |
| `tcp_keepidle`    | 60    | Seconds of idle time before the first probe |
| `tcp_keepintvl`   | 60    | Seconds between two probes                  |

TCP keep-alive matters: once the low-speed limit is removed, it is what
allows detecting that the server is not reachable anymore, instead of
waiting forever.

### Other queries

The default behavior of curl is kept for the queries that do not send a
file: for a `SELECT`, an abort is harmless and protects against a server
that does not answer anymore. Some statements can nevertheless be silent
for a long time (e.g. `INSERT ... SELECT`, `OPTIMIZE TABLE`, synchronous
mutations). The curl options can then be provided for one query with the
`curl_options` parameter of
[`dbSendQuery()`](https://dbi.r-dbi.org/reference/dbSendQuery.html):

``` r

long_query_options <- list(
  low_speed_time = 0,
  low_speed_limit = 0,
  tcp_keepalive = 1,
  tcp_keepidle = 60,
  tcp_keepintvl = 60
)
dbSendQuery(
  con,
  "INSERT INTO db.tbl_copy SELECT * FROM db.tbl",
  curl_options = long_query_options
)
```

or for all the queries of a connection with the `curl_options` parameter
of [`dbConnect()`](https://dbi.r-dbi.org/reference/dbConnect.html):

``` r

con <- dbConnect(
  ClickHouseHTTP(),
  host = "localhost",
  port = 8123,
  curl_options = long_query_options
)
```

### Priority of curl options

`curl_options` is a named list passed to
[`httr2::req_options()`](https://httr2.r-lib.org/reference/req_options.html).
Any curl option can be provided (see
[`curl::curl_options()`](https://rdrr.io/pkg/curl/man/curl_options.html)).
Options are combined one by one, in increasing order of priority:

1.  the defaults of the driver for queries sending a file (table above);
2.  the `curl_options` of the connection;
3.  the `curl_options` of the query.

For example, a maximum duration can be imposed to one upload, the other
defaults being kept:

``` r

dbSendQuery(
  con,
  "INSERT INTO db.tbl FORMAT Parquet",
  file = "big_file.parquet",
  curl_options = list(timeout = 3600)
)
```

## Settings for one query and query identifier

ClickHouse
[settings](https://clickhouse.com/docs/en/operations/settings/settings/)
can be provided for one query with the `settings` parameter of
[`dbSendQuery()`](https://dbi.r-dbi.org/reference/dbSendQuery.html),
which is also available through
[`dbGetQuery()`](https://dbi.r-dbi.org/reference/dbGetQuery.html),
[`dbAppendTable()`](https://dbi.r-dbi.org/reference/dbAppendTable.html)
and
[`dbWriteTable()`](https://dbi.r-dbi.org/reference/dbWriteTable.html).
They are merged with the settings of the connection for this query only:
when a setting is given in both places, the value given for the query is
used, and the next queries are not affected.

``` r

dbGetQuery(
  con,
  "SELECT count() FROM db.tbl",
  settings = list(max_threads = 2, max_execution_time = 60)
)
```

The `query_id` parameter gives an identifier to the query. It must be
unique among the running queries of the user. Knowing the identifier of
a query is what allows waiting for its end after a failure.

``` r

new_query_id <- function(prefix = "query") {
  paste0(
    prefix,
    "-",
    format(Sys.time(), "%Y%m%d%H%M%S"),
    "-",
    paste(sample(c(letters, 0:9), 12, replace = TRUE), collapse = "")
  )
}
qid <- new_query_id("insert")
dbAppendTable(con, "tbl", value, database = "db", query_id = qid)
```

## Recovering from a failure on the client side

### Waiting for the end of the query

[`ch_wait_query()`](https://patzaw.github.io/neo2R/reference/ch_wait_query.md)
returns when no query with the provided identifier is running anymore
for the user of the connection.

``` r

ch_wait_query(con, qid)
```

How it works and what it implies:

- It sends a trivial query with the same identifier and the ClickHouse
  setting `replace_running_query = 1`. ClickHouse runs this new query
  only when the former one is gone.
- **ClickHouse is asked to cancel the running query**, but the query can
  also finish normally instead: in our tests, long inserts ended with
  all their rows, whereas a long `SELECT` was cancelled. The function
  therefore tells nothing about the outcome of the query: **what was
  actually written has to be checked afterwards**.
- If no query with this identifier is running, or if the identifier was
  never used, the function returns immediately.
- No privilege on system tables is required, contrary to solutions based
  on `system.processes` or `KILL QUERY`. The function only applies to
  the queries of the user of the connection, who must be allowed to
  change settings.
- The wait is limited by the `max_wait` parameter (in seconds, 7 days by
  default). An error is raised if the query is still running after this
  time. The low-speed limit of curl never applies to this function.

### A complete recipe

The function below inserts a file in a table expected to be empty, and
makes sure that the table is in a known state before doing anything
else.

``` r

insert_file <- function(con, table, file, n_expected) {
  qid <- new_query_id("insert")
  res <- try(
    dbSendQuery(
      con,
      sprintf("INSERT INTO %s FORMAT Parquet", table),
      file = file,
      query_id = qid
    ),
    silent = TRUE
  )
  if (!inherits(res, "try-error")) {
    return(invisible(TRUE))
  }
  message("The insertion failed in R: ", conditionMessage(attr(res, "condition")))

  ## 1. The insert may still be running in ClickHouse: wait for its end.
  ##    If the wait itself fails, the error is not caught: the table must
  ##    not be modified when the state of the query is unknown.
  ch_wait_query(con, qid)

  ## 2. The table does not change anymore: check what was written
  n <- dbGetQuery(
    con,
    sprintf("SELECT count() AS n FROM %s", table),
    use_session = FALSE
  )$n
  if (n == n_expected) {
    message("The insertion was completed by ClickHouse")
    return(invisible(TRUE))
  }

  ## 3. Only now is it safe to clean the table and to try again
  dbSendQuery(con, sprintf("TRUNCATE TABLE %s", table), use_session = FALSE)
  stop("The insertion failed: the table was emptied and can be filled again")
}
```

Counting rows is a simple check when the table is empty before the
insertion. Other situations require a check adapted to the data (e.g. a
batch identifier stored in a column).

## Connections using a session

A ClickHouse session runs one query at a time. When a connection is
created with `use_session = TRUE` and a query fails in R while it is
still running in ClickHouse, the session stays busy: the next queries of
the connection are refused (`SESSION_IS_LOCKED` error) until the query
has ended.

- [`ch_wait_query()`](https://patzaw.github.io/neo2R/reference/ch_wait_query.md)
  always sends its request outside the session: it can be called with
  the connection that sent the query.
- The `use_session` parameter of
  [`dbSendQuery()`](https://dbi.r-dbi.org/reference/dbSendQuery.html)
  (also available through
  [`dbGetQuery()`](https://dbi.r-dbi.org/reference/dbGetQuery.html))
  allows sending any other query outside the session of the connection
  by setting it to `FALSE`. It has no effect on a connection created
  without session.

``` r

dbGetQuery(con, "SELECT count() AS n FROM db.tbl", use_session = FALSE)
```

Outside the session, the default database chosen with the `dbname`
parameter of
[`dbConnect()`](https://dbi.r-dbi.org/reference/dbConnect.html), the
temporary tables and the `SET` statements of the session do not apply:
the names of the tables should be qualified with the name of their
database, as in the examples of this document.

## Trying it without large data

A long insertion can be simulated with a table in which each row takes
one second to insert, and settings making ClickHouse process the rows
one by one. A failure on the client side is then obtained with the
`timeout` curl option.

``` r

dbSendQuery(con, "CREATE DATABASE IF NOT EXISTS test_long")
dbSendQuery(
  con,
  paste(
    "CREATE TABLE test_long.slow",
    "(a Int32, s UInt8 MATERIALIZED sleepEachRow(1))",
    "ENGINE = MergeTree() ORDER BY a"
  )
)
slow_settings <- list(
  function_sleep_max_microseconds_per_block = 0,
  max_insert_block_size = 1,
  min_insert_block_size_rows = 1,
  min_insert_block_size_bytes = 1,
  input_format_parquet_max_block_size = 1,
  input_format_parallel_parsing = 0,
  max_threads = 1
)
f <- tempfile(fileext = ".parquet")
arrow::write_parquet(data.frame(a = 1:10), f)

## The insertion takes 10 seconds: R gives up after 3 seconds
qid <- new_query_id("slow")
try(dbSendQuery(
  con,
  "INSERT INTO test_long.slow FORMAT Parquet",
  file = f,
  settings = slow_settings,
  query_id = qid,
  curl_options = list(timeout = 3)
))

## The table is still empty...
dbGetQuery(con, "SELECT count() AS n FROM test_long.slow")

## ... but the insertion is going on in ClickHouse.
## The following call returns about 7 seconds later.
ch_wait_query(con, qid)

## The rows are now in the table and no other one will arrive
dbGetQuery(con, "SELECT count() AS n FROM test_long.slow")

dbSendQuery(con, "DROP DATABASE test_long")
```
