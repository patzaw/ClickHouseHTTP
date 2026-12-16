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
