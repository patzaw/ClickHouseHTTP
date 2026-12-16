## ----setup, include = FALSE---------------------------------------------------------------------------------
library(knitr)
library(ClickHouseHTTP)

## ----eval=FALSE---------------------------------------------------------------------------------------------
# library(DBI)
# library(ClickHouseHTTP)
# con <- dbConnect(
#   ClickHouseHTTP(),
#   host = "localhost",
#   port = 8123
# )

## ----eval=FALSE---------------------------------------------------------------------------------------------
# dbSendQuery(
#   con,
#   "INSERT INTO db.tbl FORMAT Parquet",
#   file = "big_file.parquet"
# )

## ----eval=FALSE---------------------------------------------------------------------------------------------
# long_query_options <- list(
#   low_speed_time = 0,
#   low_speed_limit = 0,
#   tcp_keepalive = 1,
#   tcp_keepidle = 60,
#   tcp_keepintvl = 60
# )
# dbSendQuery(
#   con,
#   "INSERT INTO db.tbl_copy SELECT * FROM db.tbl",
#   curl_options = long_query_options
# )

## ----eval=FALSE---------------------------------------------------------------------------------------------
# con <- dbConnect(
#   ClickHouseHTTP(),
#   host = "localhost",
#   port = 8123,
#   curl_options = long_query_options
# )

## ----eval=FALSE---------------------------------------------------------------------------------------------
# dbSendQuery(
#   con,
#   "INSERT INTO db.tbl FORMAT Parquet",
#   file = "big_file.parquet",
#   curl_options = list(timeout = 3600)
# )

## ----eval=FALSE---------------------------------------------------------------------------------------------
# dbGetQuery(
#   con,
#   "SELECT count() FROM db.tbl",
#   settings = list(max_threads = 2, max_execution_time = 60)
# )

## ----eval=FALSE---------------------------------------------------------------------------------------------
# new_query_id <- function(prefix = "query") {
#   paste0(
#     prefix,
#     "-",
#     format(Sys.time(), "%Y%m%d%H%M%S"),
#     "-",
#     paste(sample(c(letters, 0:9), 12, replace = TRUE), collapse = "")
#   )
# }
# qid <- new_query_id("insert")
# dbAppendTable(con, "tbl", value, database = "db", query_id = qid)

## ----eval=FALSE---------------------------------------------------------------------------------------------
# ch_wait_query(con, qid)

## ----eval=FALSE---------------------------------------------------------------------------------------------
# insert_file <- function(con, table, file, n_expected) {
#   qid <- new_query_id("insert")
#   res <- try(
#     dbSendQuery(
#       con,
#       sprintf("INSERT INTO %s FORMAT Parquet", table),
#       file = file,
#       query_id = qid
#     ),
#     silent = TRUE
#   )
#   if (!inherits(res, "try-error")) {
#     return(invisible(TRUE))
#   }
#   message("The insertion failed in R: ", conditionMessage(attr(res, "condition")))
# 
#   ## 1. The insert may still be running in ClickHouse: wait for its end.
#   ##    If the wait itself fails, the error is not caught: the table must
#   ##    not be modified when the state of the query is unknown.
#   ch_wait_query(con, qid)
# 
#   ## 2. The table does not change anymore: check what was written
#   n <- dbGetQuery(
#     con,
#     sprintf("SELECT count() AS n FROM %s", table),
#     use_session = FALSE
#   )$n
#   if (n == n_expected) {
#     message("The insertion was completed by ClickHouse")
#     return(invisible(TRUE))
#   }
# 
#   ## 3. Only now is it safe to clean the table and to try again
#   dbSendQuery(con, sprintf("TRUNCATE TABLE %s", table), use_session = FALSE)
#   stop("The insertion failed: the table was emptied and can be filled again")
# }

## ----eval=FALSE---------------------------------------------------------------------------------------------
# dbGetQuery(con, "SELECT count() AS n FROM db.tbl", use_session = FALSE)

## ----eval=FALSE---------------------------------------------------------------------------------------------
# dbSendQuery(con, "CREATE DATABASE IF NOT EXISTS test_long")
# dbSendQuery(
#   con,
#   paste(
#     "CREATE TABLE test_long.slow",
#     "(a Int32, s UInt8 MATERIALIZED sleepEachRow(1))",
#     "ENGINE = MergeTree() ORDER BY a"
#   )
# )
# slow_settings <- list(
#   function_sleep_max_microseconds_per_block = 0,
#   max_insert_block_size = 1,
#   min_insert_block_size_rows = 1,
#   min_insert_block_size_bytes = 1,
#   input_format_parquet_max_block_size = 1,
#   input_format_parallel_parsing = 0,
#   max_threads = 1
# )
# f <- tempfile(fileext = ".parquet")
# arrow::write_parquet(data.frame(a = 1:10), f)
# 
# ## The insertion takes 10 seconds: R gives up after 3 seconds
# qid <- new_query_id("slow")
# try(dbSendQuery(
#   con,
#   "INSERT INTO test_long.slow FORMAT Parquet",
#   file = f,
#   settings = slow_settings,
#   query_id = qid,
#   curl_options = list(timeout = 3)
# ))
# 
# ## The table is still empty...
# dbGetQuery(con, "SELECT count() AS n FROM test_long.slow")
# 
# ## ... but the insertion is going on in ClickHouse.
# ## The following call returns about 7 seconds later.
# ch_wait_query(con, qid)
# 
# ## The rows are now in the table and no other one will arrive
# dbGetQuery(con, "SELECT count() AS n FROM test_long.slow")
# 
# dbSendQuery(con, "DROP DATABASE test_long")

