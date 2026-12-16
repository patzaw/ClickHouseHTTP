# Live tests of the features supporting long silent queries: per-query
# settings, query_id, curl options, session bypass and ch_wait_query().
# Skipped unless CLICKHOUSE_TEST_HOST is set (see helper-connection.R).
#
# Long queries are obtained with a table in which each row takes one second to
# insert. A failure on the client side is produced with the curl option
# `timeout`.

slow_db <- "chhttp_test_long_queries"
slow_settings <- list(
  function_sleep_max_microseconds_per_block = 0,
  max_insert_block_size = 1,
  min_insert_block_size_rows = 1,
  min_insert_block_size_bytes = 1,
  input_format_parquet_max_block_size = 1,
  input_format_parallel_parsing = 0,
  max_threads = 1
)

## Create the database and an empty slow table; both are removed at the end of
## the calling test. Returns the quoted name of the table.
local_slow_table <- function(con, env = parent.frame()) {
  tn <- sprintf(
    "`%s`.`slow_%s`",
    slow_db,
    paste(sample(letters, 10), collapse = "")
  )
  DBI::dbSendQuery(con, sprintf("CREATE DATABASE IF NOT EXISTS `%s`", slow_db))
  DBI::dbSendQuery(
    con,
    sprintf(
      paste(
        "CREATE TABLE %s (a Int32, s UInt8 MATERIALIZED sleepEachRow(1))",
        "ENGINE = MergeTree() ORDER BY a"
      ),
      tn
    )
  )
  withr::defer(
    DBI::dbSendQuery(
      con,
      sprintf("DROP TABLE IF EXISTS %s SYNC", tn),
      use_session = FALSE
    ),
    envir = env
  )
  tn
}

local_parquet <- function(n, env = parent.frame()) {
  f <- withr::local_tempfile(fileext = ".parquet", .local_envir = env)
  arrow::write_parquet(data.frame(a = seq_len(n)), f)
  f
}

new_query_id <- function() {
  paste0("chhttp-test-", paste(sample(c(letters, 0:9), 20), collapse = ""))
}

count_rows <- function(con, tn) {
  as.numeric(
    DBI::dbGetQuery(
      con,
      sprintf("SELECT count() AS n FROM %s", tn),
      use_session = FALSE
    )$n
  )
}

## Send a slow insert of n rows expected to fail on the client after `timeout`
## seconds. Returns the time at which it was sent.
expect_client_timeout <- function(con, tn, n, query_id, timeout = 2) {
  f <- local_parquet(n)
  start <- Sys.time()
  expect_error(
    DBI::dbSendQuery(
      con,
      sprintf("INSERT INTO %s FORMAT Parquet", tn),
      file = f,
      settings = slow_settings,
      query_id = query_id,
      curl_options = list(timeout = timeout)
    ),
    "[Tt]imeout|timed out"
  )
  expect_lt(as.numeric(difftime(Sys.time(), start, units = "secs")), n - 1)
  start
}

elapsed_since <- function(start) {
  as.numeric(difftime(Sys.time(), start, units = "secs"))
}

###############################################################################@
## Per-query settings ----

test_that("per-query settings apply and do not leak into the next query", {
  skip_if_no_clickhouse()
  con <- ch_test_con()
  q <- "SELECT getSetting('max_result_rows') AS v"
  ref <- as.numeric(DBI::dbGetQuery(con, q)$v)
  expect_equal(
    as.numeric(
      DBI::dbGetQuery(con, q, settings = list(max_result_rows = 4242))$v
    ),
    4242
  )
  expect_equal(as.numeric(DBI::dbGetQuery(con, q)$v), ref)
})

test_that("per-query settings do not leak in a session", {
  skip_if_no_clickhouse()
  skip_if_not_installed("withr")
  con <- ch_test_con_new(use_session = TRUE)
  skip_if(is.null(con), "Could not open a connection with a session")
  withr::defer(DBI::dbDisconnect(con))
  q <- "SELECT getSetting('max_result_rows') AS v"
  ref <- as.numeric(DBI::dbGetQuery(con, q)$v)
  expect_equal(
    as.numeric(
      DBI::dbGetQuery(con, q, settings = list(max_result_rows = 4242))$v
    ),
    4242
  )
  expect_equal(as.numeric(DBI::dbGetQuery(con, q)$v), ref)
})

test_that("per-query settings override connection settings", {
  skip_if_no_clickhouse()
  skip_if_not_installed("withr")
  con <- ch_test_con_new(settings = list(max_result_rows = 1111))
  skip_if(is.null(con), "Could not open a connection with custom settings")
  withr::defer(DBI::dbDisconnect(con))
  q <- "SELECT getSetting('max_result_rows') AS v"
  expect_equal(as.numeric(DBI::dbGetQuery(con, q)$v), 1111)
  expect_equal(
    as.numeric(
      DBI::dbGetQuery(con, q, settings = list(max_result_rows = 2222))$v
    ),
    2222
  )
  expect_equal(as.numeric(DBI::dbGetQuery(con, q)$v), 1111)
})

test_that("setting values with special characters are transmitted", {
  skip_if_no_clickhouse()
  con <- ch_test_con()
  out <- DBI::dbGetQuery(
    con,
    "SELECT timezone() AS tz, now() AS t",
    settings = list(session_timezone = "Europe/Rome")
  )
  expect_identical(out$tz, "Europe/Rome")
  ## the per-query time zone is used to interpret the result
  expect_identical(attr(out$t, "tzone"), "Europe/Rome")
  expect_lt(abs(as.numeric(difftime(out$t, Sys.time(), units = "secs"))), 30)
})

test_that("query_id is transmitted to ClickHouse", {
  skip_if_no_clickhouse()
  con <- ch_test_con()
  qid <- new_query_id()
  expect_identical(
    DBI::dbGetQuery(con, "SELECT queryID() AS id", query_id = qid)$id,
    qid
  )
  expect_identical(
    DBI::dbGetQuery(
      con,
      "SELECT queryID() AS id",
      settings = list(query_id = qid)
    )$id,
    qid
  )
})

###############################################################################@
## Session bypass ----

test_that("use_session = FALSE runs the query outside the session", {
  skip_if_no_clickhouse()
  skip_if_not_installed("withr")
  con <- ch_test_con_new(use_session = TRUE)
  skip_if(is.null(con), "Could not open a connection with a session")
  withr::defer(DBI::dbDisconnect(con))
  DBI::dbSendQuery(con, "CREATE TEMPORARY TABLE chhttp_tmp_t (a Int32)")
  expect_true(DBI::dbGetQuery(con, "EXISTS TEMPORARY TABLE chhttp_tmp_t")[[1]])
  expect_false(
    DBI::dbGetQuery(
      con,
      "EXISTS TEMPORARY TABLE chhttp_tmp_t",
      use_session = FALSE
    )[[1]]
  )
})

###############################################################################@
## Statement sent in the URL ----

test_that("a statement with reserved characters is sent with a file", {
  skip_if_no_clickhouse()
  skip_if_not_installed("withr")
  con <- ch_test_con()
  DBI::dbSendQuery(con, sprintf("CREATE DATABASE IF NOT EXISTS `%s`", slow_db))
  tn <- "t+a&b#c%41"
  DBI::dbWriteTable(
    con,
    tn,
    data.frame(x = 1:3),
    database = slow_db,
    overwrite = TRUE
  )
  withr::defer(DBI::dbRemoveTable(con, tn, database = slow_db))
  expect_equal(DBI::dbReadTable(con, tn, database = slow_db)$x, 1:3)
  DBI::dbAppendTable(con, tn, data.frame(x = 4:5), database = slow_db)
  expect_equal(sort(DBI::dbReadTable(con, tn, database = slow_db)$x), 1:5)
})

test_that("dbAppendTable() forwards query arguments", {
  skip_if_no_clickhouse()
  skip_if_not_installed("withr")
  con <- ch_test_con()
  tn <- local_slow_table(con)
  bare <- gsub("`", "", sub("^.*\\.", "", tn))
  start <- Sys.time()
  expect_error(
    DBI::dbAppendTable(
      con,
      bare,
      data.frame(a = 1:6),
      database = slow_db,
      settings = slow_settings[
        names(slow_settings) != "input_format_parquet_max_block_size"
      ],
      query_id = (qid <- new_query_id()),
      curl_options = list(timeout = 2)
    ),
    "[Tt]imeout|timed out"
  )
  expect_true(ch_wait_query(con, qid))
})

###############################################################################@
## Client-side failure and ch_wait_query() ----

test_that("an insert aborted by the client goes on in ClickHouse and ch_wait_query() waits for its end", {
  skip_if_no_clickhouse()
  skip_if_not_installed("withr")
  con <- ch_test_con()
  tn <- local_slow_table(con)
  n <- 8
  qid <- new_query_id()

  start <- expect_client_timeout(con, tn, n, qid, timeout = 2)
  ## The client gave up while ClickHouse was still inserting
  expect_lt(elapsed_since(start), n - 2)

  expect_true(ch_wait_query(con, qid))
  ## The wait lasted until the end of the insert, well after the client error.
  ## The insert is asked to cancel: it ends at the latest when it would have
  ## finished normally.
  waited_until <- elapsed_since(start)
  expect_gt(waited_until, 4)

  ## Rows written by the aborted request are in the table...
  n_after <- count_rows(con, tn)
  expect_gt(n_after, 0)
  expect_lte(n_after, n)
  ## ... and no row arrives after the wait
  Sys.sleep(4)
  expect_equal(count_rows(con, tn), n_after)
})

test_that("ch_wait_query() returns immediately for an unknown query_id", {
  skip_if_no_clickhouse()
  con <- ch_test_con()
  start <- Sys.time()
  expect_true(ch_wait_query(con, new_query_id()))
  expect_lt(elapsed_since(start), 2)
  expect_invisible(ch_wait_query(con, new_query_id()))
})

test_that("ch_wait_query() fails when max_wait is too short", {
  skip_if_no_clickhouse()
  skip_if_not_installed("withr")
  con <- ch_test_con()
  tn <- local_slow_table(con)
  qid <- new_query_id()
  expect_client_timeout(con, tn, 8, qid, timeout = 2)
  expect_error(ch_wait_query(con, qid, max_wait = 1), "already running|216")
  ## and a long enough wait then succeeds
  expect_true(ch_wait_query(con, qid))
  n_after <- count_rows(con, tn)
  Sys.sleep(3)
  expect_equal(count_rows(con, tn), n_after)
})

test_that("a connection with a session can wait for its own query", {
  skip_if_no_clickhouse()
  skip_if_not_installed("withr")
  con <- ch_test_con_new(use_session = TRUE)
  skip_if(is.null(con), "Could not open a connection with a session")
  withr::defer(DBI::dbDisconnect(con))
  tn <- local_slow_table(con)
  qid <- new_query_id()
  start <- expect_client_timeout(con, tn, 8, qid, timeout = 2)

  ## The session is busy with the insert: a query in the session is refused
  expect_error(DBI::dbGetQuery(con, "SELECT 1"), "SESSION_IS_LOCKED|locked")

  expect_true(ch_wait_query(con, qid))
  expect_gt(elapsed_since(start), 4)
  n_after <- count_rows(con, tn)
  expect_gt(n_after, 0)
  ## The session is usable again
  expect_equal(as.numeric(DBI::dbGetQuery(con, "SELECT 1 AS x")$x), 1)
  Sys.sleep(3)
  expect_equal(count_rows(con, tn), n_after)
})

test_that("a low-speed limit set by the caller aborts a silent upload", {
  skip_if_no_clickhouse()
  skip_if_not_installed("withr")
  con <- ch_test_con()
  tn <- local_slow_table(con)
  f <- local_parquet(12)
  qid <- new_query_id()
  expect_error(
    DBI::dbSendQuery(
      con,
      sprintf("INSERT INTO %s FORMAT Parquet", tn),
      file = f,
      settings = slow_settings,
      query_id = qid,
      curl_options = list(low_speed_time = 3, low_speed_limit = 1)
    ),
    "too slow"
  )
  expect_true(ch_wait_query(con, qid))
})

test_that("ch_wait_query() ignores the low-speed limit of the connection", {
  skip_if_no_clickhouse()
  skip_if_not_installed("withr")
  ## With these options curl aborts a silent request after about 9 seconds
  con <- ch_test_con_new(
    curl_options = list(low_speed_time = 3, low_speed_limit = 1)
  )
  skip_if(is.null(con), "Could not open a connection with curl options")
  withr::defer(DBI::dbDisconnect(con))
  tn <- local_slow_table(con)
  qid <- new_query_id()
  start <- expect_client_timeout(con, tn, 18, qid, timeout = 2)
  expect_true(ch_wait_query(con, qid))
  expect_gt(elapsed_since(start), 13)
  n_after <- count_rows(con, tn)
  expect_gt(n_after, 0)
  Sys.sleep(3)
  expect_equal(count_rows(con, tn), n_after)
})

test_that("a user with limited grants can wait for its query", {
  skip_if_no_clickhouse()
  skip_if_not_installed("withr")
  con <- ch_test_con()
  tn <- local_slow_table(con)
  user <- paste0("chhttp_test_", paste(sample(letters, 10), collapse = ""))
  pw <- paste(sample(c(letters, LETTERS, 0:9), 24), collapse = "")
  created <- tryCatch(
    {
      DBI::dbSendQuery(
        con,
        sprintf("CREATE USER `%s` IDENTIFIED BY '%s'", user, pw)
      )
      TRUE
    },
    error = function(e) FALSE
  )
  skip_if(!created, "The test user cannot create users")
  withr::defer(DBI::dbSendQuery(con, sprintf("DROP USER IF EXISTS `%s`", user)))
  DBI::dbSendQuery(
    con,
    sprintf(
      "GRANT SELECT, CREATE TABLE, DROP TABLE, ALTER, INSERT ON `%s`.* TO `%s`",
      slow_db,
      user
    )
  )
  ucon <- ch_test_con_new(user = user, password = pw, dbname = slow_db)
  skip_if(is.null(ucon), "Could not connect with the limited user")
  withr::defer(DBI::dbDisconnect(ucon))

  ## This user cannot look for its query in system.processes
  qid <- new_query_id()
  start <- expect_client_timeout(ucon, tn, 8, qid, timeout = 2)
  running <- tryCatch(
    DBI::dbGetQuery(
      ucon,
      sprintf(
        "SELECT count() AS n FROM system.processes WHERE query_id = '%s'",
        qid
      )
    )$n,
    error = function(e) NA
  )
  expect_true(is.na(running) || running == 0)

  expect_true(ch_wait_query(ucon, qid))
  expect_gt(elapsed_since(start), 4)
  n_after <- count_rows(ucon, tn)
  expect_gt(n_after, 0)
  Sys.sleep(3)
  expect_equal(count_rows(ucon, tn), n_after)
})
