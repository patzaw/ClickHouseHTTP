# Offline tests of the HTTP requests built by the driver: merging of curl
# options and of ClickHouse settings, and URL building. No server needed.

build_request <- function(...) {
  ClickHouseHTTP:::.build_request(...)
}
merge_settings <- function(...) {
  ClickHouseHTTP:::.merge_settings(...)
}
long_options <- c(
  "low_speed_time",
  "low_speed_limit",
  "tcp_keepalive",
  "tcp_keepidle",
  "tcp_keepintvl"
)

###############################################################################@
## Curl options ----

test_that("queries without file keep the default behavior of curl", {
  req <- build_request(ch_dummy_con(), "SELECT 1")
  expect_identical(req$options, list(ssl_verifypeer = 0L))
})

test_that("file uploads disable the low-speed abort and enable keep-alive", {
  f <- withr::local_tempfile()
  writeLines("1", f)
  req <- build_request(ch_dummy_con(), "INSERT INTO t FORMAT CSV", file = f)
  expect_identical(
    req$options[long_options],
    list(
      low_speed_time = 0L,
      low_speed_limit = 0L,
      tcp_keepalive = 1L,
      tcp_keepidle = 60L,
      tcp_keepintvl = 60L
    )
  )
})

test_that("connection curl options apply and override upload defaults", {
  f <- withr::local_tempfile()
  writeLines("1", f)
  con <- ch_dummy_con()
  con@curl_options <- list(low_speed_time = 30L, timeout = 100L)

  req <- build_request(con, "SELECT 1")
  expect_identical(req$options$low_speed_time, 30L)
  expect_identical(req$options$timeout, 100L)
  expect_null(req$options$tcp_keepalive)

  req <- build_request(con, "INSERT INTO t FORMAT CSV", file = f)
  expect_identical(req$options$low_speed_time, 30L)
  expect_identical(req$options$low_speed_limit, 0L)
  expect_identical(req$options$tcp_keepalive, 1L)
  expect_identical(req$options$timeout, 100L)
})

test_that("query curl options override connection options and defaults", {
  f <- withr::local_tempfile()
  writeLines("1", f)
  con <- ch_dummy_con()
  con@curl_options <- list(low_speed_time = 30L, timeout = 100L)
  req <- build_request(
    con,
    "INSERT INTO t FORMAT CSV",
    file = f,
    curl_options = list(timeout = 5L, tcp_keepidle = 10L)
  )
  expect_identical(req$options$timeout, 5L)
  expect_identical(req$options$tcp_keepidle, 10L)
  expect_identical(req$options$low_speed_time, 30L)
  expect_identical(req$options$tcp_keepintvl, 60L)
})

test_that("reset_handle and ssl_verifypeer are still translated", {
  con <- ch_dummy_con()
  con@reset_handle <- TRUE
  con@ssl_verifypeer <- TRUE
  req <- build_request(con, "SELECT 1")
  expect_identical(req$options$ssl_verifypeer, 1L)
  expect_true(req$options$fresh_connect)
})

test_that("curl options must be a named list", {
  expect_error(
    build_request(ch_dummy_con(), "SELECT 1", curl_options = list(1)),
    "named list"
  )
  expect_error(
    build_request(ch_dummy_con(), "SELECT 1", curl_options = c(timeout = 1)),
    "named list"
  )
})

###############################################################################@
## Settings ----

test_that("connection settings are unchanged without query settings", {
  expect_identical(merge_settings("a=1&b=2"), "a=1&b=2")
  expect_identical(merge_settings(""), "")
})

test_that("query settings are merged and take precedence", {
  expect_identical(
    merge_settings("a=1&b=2&c=3", list(b = 20, d = "x")),
    "a=1&c=3&b=20&d=x"
  )
  expect_identical(merge_settings("", list(a = 1)), "a=1")
})

test_that("names and values of query settings are URL-encoded", {
  expect_identical(
    merge_settings("", list(session_timezone = "Europe/Rome")),
    "session_timezone=Europe%2FRome"
  )
  expect_identical(
    merge_settings("", list("a&b" = "c d=e+f%41#")),
    "a%26b=c%20d%3De%2Bf%2541%23"
  )
})

test_that("values of query settings are converted", {
  expect_identical(
    merge_settings("", list(a = TRUE, b = FALSE, c = 604800000, d = 1L)),
    "a=1&b=0&c=604800000&d=1"
  )
  expect_identical(merge_settings("", list(a = 0.5)), "a=0.5")
})

test_that("query_id is a setting and the argument takes precedence", {
  expect_identical(
    merge_settings("a=1", query_id = "q 1"),
    "a=1&query_id=q%201"
  )
  expect_identical(
    merge_settings("query_id=old", list(query_id = "s"), query_id = "arg"),
    "query_id=arg"
  )
})

test_that("invalid settings are refused", {
  expect_error(merge_settings("", list(1)), "named list")
  expect_error(merge_settings("", c(a = 1)), "named list")
  expect_error(merge_settings("", list(a = 1, a = 2)), "unique")
  expect_error(merge_settings("", list(a = 1:2)), "single")
  expect_error(merge_settings("", list(a = NA)), "single")
  expect_error(merge_settings("", list(a = NULL)), "single")
  expect_error(merge_settings("", query_id = 1), "query_id")
  expect_error(merge_settings("", query_id = c("a", "b")), "query_id")
})

test_that("a per-query session_timezone is decoded for the results", {
  expect_identical(
    ClickHouseHTTP:::.session_timezone(
      merge_settings("", list(session_timezone = "Europe/Rome"))
    ),
    "Europe/Rome"
  )
  expect_identical(
    ClickHouseHTTP:::.session_timezone("a=1&session_timezone=EST"),
    "EST"
  )
})

###############################################################################@
## URL ----

test_that("URLs of existing calls are unchanged", {
  con <- ch_dummy_con()
  con@host_path <- NA_character_
  con@session <- NA_character_
  expect_identical(build_request(con, "SELECT 1")$url, "http://localhost:8123/")
  con@settings <- "session_timezone=EST"
  expect_identical(
    build_request(con, "SELECT 1")$url,
    "http://localhost:8123/?session_timezone=EST"
  )
  con@session <- "abc"
  expect_identical(
    build_request(con, "SELECT 1")$url,
    "http://localhost:8123/?session_id=abc&session_check=1&session_timezone=EST"
  )
  f <- withr::local_tempfile()
  writeLines("1", f)
  expect_identical(
    build_request(con, "INSERT INTO `d`.`t` FORMAT Arrow", file = f)$url,
    paste0(
      "http://localhost:8123/?session_id=abc&session_check=1",
      "&session_timezone=EST&query=INSERT%20INTO%20%60d%60.%60t%60%20FORMAT%20Arrow"
    )
  )
})

test_that("the statement sent with a file is encoded once and completely", {
  con <- ch_dummy_con()
  con@host_path <- NA_character_
  con@session <- NA_character_
  f <- withr::local_tempfile()
  writeLines("1", f)
  statement <- "INSERT INTO `a+b&c#d%41` (x) SETTINGS y='%ab%' FORMAT CSV"
  url <- build_request(con, statement, file = f)$url
  expect_identical(
    url,
    paste0(
      "http://localhost:8123/?query=INSERT%20INTO%20%60a%2Bb%26c%23d%2541%60",
      "%20%28x%29%20SETTINGS%20y%3D%27%25ab%25%27%20FORMAT%20CSV"
    )
  )
  ## What ClickHouse decodes is the original statement
  expect_identical(httr2::url_parse(url)$query$query, statement)
})

test_that("the statement is in the body when there is no file", {
  req <- build_request(ch_dummy_con(), "SELECT 'a+b' AS x")
  expect_false(grepl("query=", req$url, fixed = TRUE))
  expect_identical(req$body$data, "SELECT 'a+b' AS x")
})

test_that("use_session = FALSE sends the query outside the session", {
  con <- ch_dummy_con()
  con@host_path <- NA_character_
  con@session <- "abc"
  expect_match(build_request(con, "SELECT 1")$url, "session_id=abc")
  url <- build_request(
    con,
    "SELECT 1",
    settings = "a=1",
    use_session = FALSE
  )$url
  expect_identical(url, "http://localhost:8123/?a=1")
  expect_error(build_request(con, "SELECT 1", use_session = NA))
})

###############################################################################@
## ch_wait_query ----

test_that("ch_wait_query() checks its arguments", {
  con <- ch_dummy_con()
  expect_error(ch_wait_query("con", "a"))
  expect_error(ch_wait_query(con, NA_character_))
  expect_error(ch_wait_query(con, ""))
  expect_error(ch_wait_query(con, c("a", "b")))
  expect_error(ch_wait_query(con, "a", max_wait = -1))
  expect_error(ch_wait_query(con, "a", max_wait = "1"))
})
