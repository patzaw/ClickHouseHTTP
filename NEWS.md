<!----------------------------------------------------------------------------->
<!----------------------------------------------------------------------------->
## Version 1.2.0

Support of queries during which ClickHouse stays silent for a long time
(typically the insertion of a large file), and safe recovery when such a
query fails on the client side. All the new parameters are optional: existing
code keeps working unchanged. (Implemented with Claude Code)

- Added a `curl_options` parameter (named list passed to
  `httr2::req_options()`) to `dbConnect()`, for all the queries of the
  connection, and to `dbSendQuery()`, to override them for one query.
- When a file is sent with a query (`file` parameter of `dbSendQuery()`,
  `dbAppendTable()`, `dbWriteTable()`), curl does not abort the request
  anymore when nothing is transferred during 600 seconds ("Operation too
  slow" error) and TCP keep-alive is enabled to detect dead connections
  (`low_speed_time = 0`, `low_speed_limit = 0`, `tcp_keepalive = 1`,
  `tcp_keepidle = 60`, `tcp_keepintvl = 60`), unless these options are
  provided with `curl_options`. The default behavior of curl is kept for the
  other queries.
- Added a `settings` parameter to `dbSendQuery()`: ClickHouse settings applied
  to one query only (also available through `DBI::dbGetQuery()`). They are
  merged with the settings of the connection and take precedence over them.
  Their names and values are URL-encoded.
- Added a `query_id` parameter to `dbSendQuery()`.
- Added a `use_session` parameter to `dbSendQuery()` to send a query outside
  the session of the connection.
- `dbAppendTable()` and `dbWriteTable()` pass `...` on to `dbSendQuery()`
  (e.g. `settings`, `query_id`, `curl_options`).
- Added `ch_wait_query()` to wait until a query identified by its `query_id`
  is not running anymore, without any privilege on system tables. After a
  failure on the client side, ClickHouse may keep running the query:
  waiting for its end allows to check safely what was actually written.
- Added the "Managing long queries with ClickHouseHTTP" vignette.
- Fixed the URL-encoding of statements sent along with a file: statements
  with reserved characters (`+`, `&`, `#`, `=`) or with a `%` followed by two
  hexadecimal digits were not correctly transmitted (e.g. inserting in a
  table with such characters in its name failed).

<!----------------------------------------------------------------------------->
<!----------------------------------------------------------------------------->
## Version 1.1.3

- Replaced the deprecated `arrow::read_feather()` calls used to parse Arrow
  query results with `arrow::read_ipc_file()`, removing deprecation warnings
  with current versions of the `arrow` package without changing result
  handling.
- Use `arrow::write_ipc_file()` instead of `write_feather()` when writing
  Arrow data to ClickHouse.

<!----------------------------------------------------------------------------->
<!----------------------------------------------------------------------------->
## Version 1.1.2

- Declared support for dbplyr's 2nd edition interface (`dbplyr_edition()`),
  fixing `dplyr::tbl()` and other dbplyr-based verbs which previously failed
  with "uses dbplyr's 1st edition interface, which is no longer supported" [#7](https://github.com/patzaw/ClickHouseHTTP/issues/7).
- Added a `sql_translation()` method so `as.character()`/`as.integer()`/
  `as.numeric()`/`as.logical()`/`as.Date()`/`as.POSIXct()`, `^`,
  `Sys.Date()`/`Sys.time()` and `sd()`/`var()` translate to ClickHouse's own
  conversion/aggregate functions (`toString`, `toInt64`, `toFloat64`,
  `toUInt8`, `toDate`, `toDateTime`, `pow`, `today`, `now`, `stddevSamp`,
  `varSamp`) instead of dbplyr's ANSI defaults, which ClickHouse doesn't
  recognize. (Implemented with Claude Code)
- Added `sql_table_analyze()` (no-op, ClickHouse has no `ANALYZE`) and
  `db_connection_describe()` (shows the ClickHouse server/version instead of
  just the connection class name) dbplyr methods. (Implemented with Claude
  Code)
- Added a `testthat` suite auditing dbplyr/ClickHouse SQL compatibility:
  offline SQL-rendering checks (no server needed) plus an opt-in live
  round-trip suite (set `CLICKHOUSE_TEST_HOST` to run it against a real
  server). (Implemented with Claude Code)

<!----------------------------------------------------------------------------->
<!----------------------------------------------------------------------------->
## Version 1.1.1

- Fixed timezone-qualified DateTime columns being reported as unsupported with `format = "TabSeparatedWithNamesAndTypes"`.
- `format = "TabSeparatedWithNamesAndTypes"` now uses the timezone embedded in a column's type (e.g. `DateTime('Europe/Paris')`) when present, falling back to the `session_timezone` connection setting otherwise.

<!----------------------------------------------------------------------------->
<!----------------------------------------------------------------------------->
## Version 1.1.0

- Arrow timestamp conversion now uses the `session_timezone` connection setting [#6](https://github.com/patzaw/ClickHouseHTTP/issues/6).
- Tab-separated DateTime values now match Arrow timestamps when `session_timezone` is not defined.

<!----------------------------------------------------------------------------->
<!----------------------------------------------------------------------------->
## Version 1.0.0
- Implemented `dbColumnInfo()` for `ClickHouseHTTPResult`: returns a
  data frame with `name` and `type` columns describing the R types of a
  query result. Works for both `Arrow` and `TabSeparatedWithNamesAndTypes`
  formats by parsing the buffered response content without consuming the
  result cursor, so `dbFetch()` can still be called afterwards.

<!----------------------------------------------------------------------------->
<!----------------------------------------------------------------------------->
## Version 0.99.0

- Migrated HTTP backend from `httr` to `httr2`: all requests are now built
  using the httr2 request pipeline (`request()` → `req_headers()` →
  `req_options()` → `req_perform()`).
- The `reset_handle` parameter of `dbConnect()` now maps to the httr2/curl
  `fresh_connect` option instead of the former `httr::handle_reset()`. Its
  behaviour is unchanged: set to TRUE to force a new TCP connection for each
  request rather than reusing a pooled one.
- HTTP error responses are handled manually (via `.query_success()`) rather
  than relying on httr2's automatic error raising, preserving existing
  ClickHouse exception-code detection logic.
- Minimum R version bumped to 4.1 (required by the native pipe `|>` used in
  the httr2 request pipeline).

<!----------------------------------------------------------------------------->
<!----------------------------------------------------------------------------->
## Version 0.3.5

- Bug fix (identified and corrected by Claude): `Date` columns returned as
  integers when using `format="Arrow"`. Newer ClickHouse versions send `Date`
  as Arrow `date32` directly, but the internal type-casting logic contained a
  `Date32 → int32` rule that was only ever intended as an intermediate step for
  old ClickHouse (which sent `Date` as `UInt16`). When applied to an already
  correctly typed `date32` column, it stripped the date semantics before
  conversion to R, yielding an integer instead of a `Date`. Fixed by rewriting
  the Arrow schema cast helpers (`result.R`) to generate the two-step
  `UInt16 → int32 → date32` chain only when the source column is actually
  `UInt16`, leaving `date32` and `timestamp` columns untouched.

<!----------------------------------------------------------------------------->
<!----------------------------------------------------------------------------->
## Version 0.3.4

- Don't use session by default
- Allow specifying database when manipulating tables

<!----------------------------------------------------------------------------->
<!----------------------------------------------------------------------------->
## Version 0.3.3

- Managing data type according to changes in new version of data.table (1.15.0)

<!----------------------------------------------------------------------------->
<!----------------------------------------------------------------------------->
## Version 0.3.2

- Add the possibility to use `httr::handle_reset()` when calling
`httr::POST()` to allow several independent connections in the same session:
when needed, set the "reset_handle" parameter to TRUE when calling `dbConnect()`

<!----------------------------------------------------------------------------->
<!----------------------------------------------------------------------------->
## Version 0.3.0

- `extended_headers` parameter in `dbConnect()`
- check current ClickHouse user in `dbConnect()`
- New contributor: https://github.com/eusebiu

<!----------------------------------------------------------------------------->
<!----------------------------------------------------------------------------->
## Version 0.2.0

`path` parameter in `dbConnect()` => use of a reverse proxy

<!----------------------------------------------------------------------------->
<!----------------------------------------------------------------------------->
## Version 0.1.3

`quote=""` when calling `data.table::fread()`

<!----------------------------------------------------------------------------->
<!----------------------------------------------------------------------------->
## Version 0.1.2

Explicit references to functions from dependencies


<!----------------------------------------------------------------------------->
<!----------------------------------------------------------------------------->
## Version 0.1.1

Better support of "TabSeparatedWithNamesAndTypes" format

<!----------------------------------------------------------------------------->
<!----------------------------------------------------------------------------->
## Version 0.1.0

- First version
