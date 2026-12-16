###############################################################################@
## ClickHouseHTTPConnection----
#' ClickHouseHTTPConnection class.
#'
#' @export
#'
setClass(
  "ClickHouseHTTPConnection",
  contains = "DBIConnection",
  slots = list(
    host = "character",
    port = "integer",
    user = "character",
    password = "function",
    https = "logical",
    ssl_verifypeer = "logical",
    host_path = "character",
    session = "character",
    convert_uint = "logical",
    extended_headers = "list",
    reset_handle = "logical",
    settings = "character",
    curl_options = "list"
  )
)

###############################################################################@
## dbIsValid ----
##
setMethod(
  "dbIsValid",
  "ClickHouseHTTPConnection",
  function(dbObj, ...) {
    toRet <- try(.check_db_session(dbObj), silent = TRUE)
    if (inherits(toRet, "try-error")) {
      v <- FALSE
      attr(v, "m") <- as.character(toRet)
      toRet <- v
    }
    if (!toRet) {
      warning(attr(toRet, "m"))
      toRet <- as.logical(toRet)
    }
    return(toRet)
  }
)

###############################################################################@
## dbDisconnect ----
##
setMethod(
  "dbDisconnect",
  "ClickHouseHTTPConnection",
  function(conn, ...) {
    xn <- deparse(substitute(conn))
    conn@session <- paste0(conn@session, "off")
    assign(xn, conn, envir = parent.frame(n = 1))
    return(invisible(TRUE))
  }
)

###############################################################################@
## dbSendQuery ----
#' Send SQL query to ClickHouse
#'
#' @param conn a ClickHouseHTTPConnection object created
#' with [`dbConnect()`][ClickHouseHTTPDriver-class]
#' @param statement the SQL query statement
#' @param format the format used by ClickHouse to send the results.
#' Two formats are supported:
#' "Arrow" (default) and "TabSeparatedWithNamesAndTypes"
#' @param file a path to a file to send along the query (default: NA)
#' @param settings a named list of
#' [ClickHouse
#' settings](https://clickhouse.com/docs/en/operations/settings/settings/)
#' applied to this query only (default: `list()`). They are merged with the
#' settings given to [`dbConnect()`][ClickHouseHTTPDriver-class]: when a
#' setting is given in both places, the value given here is used. Each value
#' must be a single non-missing character, numeric or logical value.
#' @param query_id a single character value identifying the query in
#' ClickHouse (default: `NULL`, ClickHouse generates one). It is a shortcut
#' for `settings = list(query_id = ...)` and takes precedence over it.
#' A known `query_id` allows to wait for the end of the query with
#' [ch_wait_query()] after a failure on the client side.
#' @param curl_options a named list of curl options, passed to
#' [httr2::req_options()], for this query only (default: `list()`).
#' They take precedence over the `curl_options` given to
#' [`dbConnect()`][ClickHouseHTTPDriver-class], option by option.
#' See the section "Long queries" below.
#' @param use_session a logical (default: `TRUE`). If `FALSE`, the query
#' is sent outside the session of the connection (it has no effect
#' on a connection created with `use_session = FALSE`). A ClickHouse session
#' runs one query at a time: a query sent outside of it is not blocked by a
#' query still running in the session. Outside the session, the default
#' database chosen with the `dbname` parameter of
#' [`dbConnect()`][ClickHouseHTTPDriver-class], the temporary tables and
#' the `SET` statements of the session do not apply.
#' @param ... Other parameters passed on to methods
#'
#' @return A ClickHouseHTTPResult object
#'
#' @section Long queries:
#'
#' ClickHouse sends nothing through the HTTP interface until a query is
#' finished, and, by default, the curl package aborts a request when
#' less than 1 byte per second is transferred during 600 seconds
#' ("Operation too slow" error). **When the client aborts a request,
#' ClickHouse may keep running the query**: the rows of an aborted
#' `INSERT` can become visible after the error is raised in R.
#'
#' - When `file` is provided (this is also the case for `dbAppendTable()` and
#' `dbWriteTable()`), the following curl options are set, unless they are
#' provided by the `curl_options` parameter of `dbConnect()` or of
#' `dbSendQuery()`: `low_speed_time = 0` and `low_speed_limit = 0` (no abort
#' of a silent request), `tcp_keepalive = 1`, `tcp_keepidle = 60` and
#' `tcp_keepintvl = 60` (detection of dead connections).
#' - The default behavior of curl is kept for the other queries.
#' For long silent statements (e.g. `INSERT ... SELECT`, `OPTIMIZE`),
#' provide these options with the `curl_options` parameter.
#' - To recover from a failure on the client side, provide a `query_id` and
#' call [ch_wait_query()] before checking what was actually written.
#'
#' @details Both format have their pros and cons:
#'
#' - **Arrow** (default):
#'    - fast for long tables but slow for wide tables
#'    - fast with Array columns
#'    - Date and DateTime columns are returned as UInt16 and UInt32
#'    respectively: by default, ClickHouseHTTP interpret them as Date and
#'    POSIXct columns but cannot make the difference with actual UInt16 and
#'    UInt32
#'
#' - **TabSeparatedWithNamesAndTypes**:
#'    - in general faster than Arrow
#'    - fast for wide tables but slow for long tables
#'    - slow with Array columns
#'    - Special characters are not well interpreted. In such cases, the function
#'    below can be useful but can also take time.
#'
#' \preformatted{
#'       .sp_ch_recov <- function(x){
#'          stringi::stri_replace_all_regex(
#'             x,
#'             c(
#'                "\\\\n", "\\\\t",  "\\\\r", "\\\\b",
#'                "\\\\a", "\\\\f", "\\\\'",  "\\\\\\\\"
#'             ),
#'             c("\n", "\t", "\r", "\b", "\a", "\f", "'", "\\\\"),
#'             vectorize_all=FALSE
#'          )
#'       }
#' }
#'
#' @note Time zones: `toTimeZone()` calls in SQL queries are ignored when
#' `format = "Arrow"` and are not correctly interpreted when
#' `format = "TabSeparatedWithNamesAndTypes"`. It is preferable to set the
#' time zone through the `settings` parameter of [DBI::dbConnect()], for
#' example `settings = list(session_timezone = "CET")`.
#'
#' @example supp/examples/global-example.R
#'
#' @seealso [ClickHouseHTTPResult-class]
#'
#' @rdname ClickHouseHTTPConnection-class
#'
#' @export
#'
setMethod(
  "dbSendQuery",
  c("ClickHouseHTTPConnection", "character"),
  function(
    conn,
    statement,
    format = c("Arrow", "TabSeparatedWithNamesAndTypes"),
    file = NA,
    settings = list(),
    query_id = NULL,
    curl_options = list(),
    use_session = TRUE,
    ...
  ) {
    format <- match.arg(format)
    q_settings <- .merge_settings(conn@settings, settings, query_id)
    query <- statement
    if (
      length(grep(
        "^[[:space:]]*(SELECT|DESC|DESCRIBE|SHOW|WITH|EXISTS)[[:space:]]+",
        statement,
        value = T,
        ignore.case = TRUE
      )) ==
        1
    ) {
      query <- paste(query, "FORMAT", format)
    }
    r <- .send_query(
      dbc = conn,
      query = query,
      file = file,
      settings = q_settings,
      curl_options = curl_options,
      use_session = use_session
    )
    v <- .query_success(r)
    if (!v) {
      m <- attr(v, "m")
      if (length(grep("Arrow data format", m)) > 0) {
        m <- paste0(
          m,
          '\n\n   Issue with Arrow data format: ',
          'try using format="TabSeparatedWithNamesAndTypes", ',
          'or converting unsupported data type in the query ',
          '(e.g. "SELECT toString(uuidColName) as uuidColName")'
        )
      }
      stop(m)
    }
    resEnv <- new.env(parent = emptyenv())
    resEnv$content <- if (httr2::resp_has_body(r)) {
      httr2::resp_body_raw(r)
    } else {
      raw(0)
    }
    resEnv$ch_summary <- lapply(
      jsonlite::fromJSON(httr2::resp_header(r, "x-clickhouse-summary")),
      as.numeric
    )
    resEnv$fetched <- FALSE
    ## The settings used for this query are kept with the result
    ## (e.g. session_timezone is needed to interpret the values)
    conn@settings <- q_settings
    return(new(
      "ClickHouseHTTPResult",
      sql = statement,
      env = resEnv,
      conn = conn,
      format = format
    ))
  }
)
###############################################################################@
## show ----
##
setMethod("show", "ClickHouseHTTPConnection", function(object) {
  cat("<ClickHouseHTTPConnection>\n")
  if (DBI::dbIsValid(object)) {
    cat(sprintf(
      "   %s://%s@%s:%s\n",
      ifelse(object@https, "https", "http"),
      object@user,
      object@host,
      object@port
    ))
  } else {
    cat("   DISCONNECTED\n")
  }
})

###############################################################################@
## dbGetInfo ----
#' Information about the ClickHouse database
#'
#' @param dbObj a ClickHouseHTTPConnection object
#'
#' @return A list with the following elements:
#' - name: "ClickHouseHTTPConnection"
#' - db.version: the version of ClickHouse
#' - uptime: ClickHouse uptime
#' - dbname: the default database
#' - username: user name
#' - host: ClickHouse host
#' - port: ClickHouse port
#' - https: Is the connection using HTTPS protocol instead of HTTP
#'
#' @rdname ClickHouseHTTPConnection-class
#'
#' @export
#'
setMethod(
  "dbGetInfo",
  "ClickHouseHTTPConnection",
  function(dbObj, ...) {
    chinfo <- DBI::dbGetQuery(
      dbObj,
      paste(
        "SELECT version() as version, uptime() as uptime",
        ", currentDatabase() as database"
      )
    )
    return(list(
      name = "ClickHouseHTTPConnection",
      db.version = chinfo$version,
      uptime = chinfo$uptime,
      dbname = chinfo$database,
      username = dbObj@user,
      host = dbObj@host,
      port = dbObj@port,
      https = dbObj@https
    ))
  }
)

###############################################################################@
## dbListTables ----
#' List tables in ClickHouse
#'
#' @param conn a ClickHouseHTTPConnection object created
#' with [`dbConnect()`][ClickHouseHTTPDriver-class]
#' @param database the database to consider. If NA (default), the default
#' database or  the one in use in the session (if a session is defined).
#' @param ... Other parameters passed on to methods
#'
#' @return A vector of character with table names.
#'
#' @rdname ClickHouseHTTPConnection-class
#'
setMethod(
  "dbListTables",
  "ClickHouseHTTPConnection",
  function(conn, database = NA, ...) {
    if (is.na(database)) {
      qdb <- ""
    } else {
      qdb <- paste(" FROM", DBI::dbQuoteIdentifier(conn, database))
    }
    return(
      as.character(DBI::dbGetQuery(
        conn,
        sprintf(
          "SHOW TABLES%s",
          qdb
        )
      )[[1]])
    )
  }
)

###############################################################################@
## dbDataType ----
##
setMethod(
  "dbDataType",
  "ClickHouseHTTPConnection",
  function(dbObj, obj, ...) {
    return(DBI::dbDataType(ClickHouseHTTP(), obj))
  },
  valueClass = "character"
)

###############################################################################@
## dbQuoteIdentifier.character ----
##
setMethod(
  "dbQuoteIdentifier",
  c("ClickHouseHTTPConnection", "character"),
  function(conn, x, ...) {
    if (anyNA(x)) {
      stop("Input to dbQuoteIdentifier must not contain NA.")
    } else {
      x <- gsub('\\', '\\\\', x, fixed = TRUE)
      x <- gsub('`', '\\`', x, fixed = TRUE)
      return(DBI::SQL(paste0('`', x, '`')))
    }
  }
)

###############################################################################@
## dbQuoteIdentifier.SQL ----
##
setMethod(
  "dbQuoteIdentifier",
  c("ClickHouseHTTPConnection", "SQL"),
  function(conn, x, ...) {
    return(x)
  }
)

###############################################################################@
## dbQuoteString.character ----
##
setMethod(
  "dbQuoteString",
  c("ClickHouseHTTPConnection", "character"),
  function(conn, x, ...) {
    x <- gsub('\\', '\\\\', x, fixed = TRUE)
    x <- gsub("'", "\\'", x, fixed = TRUE)
    return(DBI::SQL(ifelse(is.na(x), "NULL", paste0("'", x, "'"))))
  }
)

###############################################################################@
## dbQuoteString.SQL ----
##
setMethod(
  "dbQuoteString",
  c("ClickHouseHTTPConnection", "SQL"),
  function(conn, x, ...) {
    return(x)
  }
)

###############################################################################@
## dbExistsTable ----
#' Does a table exist?
#'
#' @param conn a ClickHouseHTTPConnection object created
#' with [`dbConnect()`][ClickHouseHTTPDriver-class]
#' @param name the table name
#' @param database the database to consider. If NA (default), the default
#' database or  the one in use in the session (if a session is defined).
#' @param ... Other parameters passed on to methods
#'
#' @return A logical.
#'
#' @rdname ClickHouseHTTPConnection-class
#'
setMethod(
  "dbExistsTable",
  c("ClickHouseHTTPConnection", "character"),
  function(conn, name, database = NA, ...) {
    qname <- DBI::dbQuoteIdentifier(conn, name)
    if (is.na(database)) {
      qdb <- ""
    } else {
      qdb <- paste0(DBI::dbQuoteIdentifier(conn, database), ".")
    }
    return(DBI::dbGetQuery(
      conn,
      sprintf(
        "EXISTS %s%s",
        qdb,
        qname
      )
    )[[1]])
  }
)

###############################################################################@
## dbReadTable ----
#' Read database tables as data frames
#'
#' @param conn a ClickHouseHTTPConnection object created
#' with [`dbConnect()`][ClickHouseHTTPDriver-class]
#' @param name the table name
#' @param database the database to consider. If NA (default), the default
#' database or  the one in use in the session (if a session is defined).
#' @param ... Other parameters passed on to methods
#'
#' @return A data.frame.
#'
#' @rdname ClickHouseHTTPConnection-class
#'
setMethod(
  "dbReadTable",
  c("ClickHouseHTTPConnection", "character"),
  function(conn, name, database = NA, ...) {
    qname <- DBI::dbQuoteIdentifier(conn, name)
    if (is.na(database)) {
      qdb <- ""
    } else {
      qdb <- paste0(DBI::dbQuoteIdentifier(conn, database), ".")
    }
    ## Identify UUID columns for converting them in String
    coltype <- DBI::dbGetQuery(
      conn,
      paste0("DESCRIBE TABLE ", qdb, qname)
    )[, c("name", "type")]
    if (any(coltype$type == "UUID")) {
      query <- paste(
        "SELECT",
        paste(
          ifelse(
            coltype$type == "UUID",
            sprintf(
              "toString(%s) as %s",
              DBI::dbQuoteIdentifier(conn, coltype$name),
              DBI::dbQuoteIdentifier(conn, coltype$name)
            ),
            DBI::dbQuoteIdentifier(conn, coltype$name)
          ),
          collapse = ", "
        )
      )
    } else {
      query <- "SELECT *"
    }
    return(DBI::dbGetQuery(
      conn,
      paste(query, "FROM ", qdb, qname),
      ...
    ))
  }
)

###############################################################################@
## dbListFields ----
#' List field names of a table
#'
#' @param conn a ClickHouseHTTPConnection object created
#' with [`dbConnect()`][ClickHouseHTTPDriver-class]
#' @param name the table name
#' @param database the database to consider. If NA (default), the default
#' database or  the one in use in the session (if a session is defined).
#' @param ... Other parameters passed on to methods
#'
#' @return A vector of character with column names.
#'
#' @rdname ClickHouseHTTPConnection-class
#'
setMethod(
  "dbListFields",
  c("ClickHouseHTTPConnection", "character"),
  function(conn, name, database = NA, ...) {
    qname <- DBI::dbQuoteIdentifier(conn, name)
    if (is.na(database)) {
      qdb <- ""
    } else {
      qdb <- paste0(DBI::dbQuoteIdentifier(conn, database), ".")
    }
    return(DBI::dbGetQuery(conn, paste0("DESCRIBE TABLE ", qdb, qname))$name)
  }
)

###############################################################################@
## dbRemoveTable ----
#' Remove a table from the database
#'
#' @param conn a ClickHouseHTTPConnection object created
#' with [`dbConnect()`][ClickHouseHTTPDriver-class]
#' @param name the table name
#' @param database the database to consider. If NA (default), the default
#' database or  the one in use in the session (if a session is defined).
#' @param ... Other parameters passed on to methods
#'
#' @return `invisible(TRUE)`
#'
#' @rdname ClickHouseHTTPConnection-class
#'
setMethod(
  "dbRemoveTable",
  "ClickHouseHTTPConnection",
  function(conn, name, database = NA, ...) {
    qname <- DBI::dbQuoteIdentifier(conn, name)
    if (is.na(database)) {
      qdb <- ""
    } else {
      qdb <- paste0(DBI::dbQuoteIdentifier(conn, database), ".")
    }
    DBI::dbSendQuery(conn, paste0("DROP TABLE ", qdb, qname))
    return(invisible(TRUE))
  }
)

###############################################################################@
## dbCreateTable ----
#' Create a table in ClickHouse
#'
#' @param conn a ClickHouseHTTPConnection object created
#' with [`dbConnect()`][ClickHouseHTTPDriver-class]
#' @param name the name of the table to create
#' @param fields a character vector with the name of the fields and their
#' ClickHouse type
#' (e.g.
#' `c("text_col String", "num_col Nullable(Float64)", "nul_col Array(Int32)")`
#' )
#' @param database the database to consider. If NA (default), the default
#' database or  the one in use in the session (if a session is defined).
#' @param engine the ClickHouse table engine as described in ClickHouse
#' [documentation](https://clickhouse.com/docs/en/engines/table-engines/).
#' Examples:
#' - `"TinyLog"` (default)
#' - `"MergeTree() ORDER BY (expr)"`
#' (expr generally correspond to fields separated by ",")
#' @param overwrite if TRUE and if a table with the same name exists,
#' then it is deleted before creating the new one (default: FALSE)
#' @param row.names unsupported parameter (add for compatibility reason)
#' @param temporary unsupported parameter (add for compatibility reason)
#' @param ... for compatibility purpose; not used
#'
#' @return dbCreateTable() returns TRUE, invisibly.
#'
#' @example supp/examples/global-example.R
#'
#' @rdname ClickHouseHTTPConnection-class
#'
#' @export
#'
setMethod(
  "dbCreateTable",
  "ClickHouseHTTPConnection",
  function(
    conn,
    name,
    fields,
    database = NA,
    engine = "TinyLog",
    overwrite = FALSE,
    ...,
    row.names = NULL,
    temporary = FALSE
  ) {
    qname <- DBI::dbQuoteIdentifier(conn, name)
    if (overwrite && DBI::dbExistsTable(conn, qname)) {
      DBI::dbRemoveTable(conn, qname, database = database)
    }
    if (is.na(database)) {
      qdb <- ""
    } else {
      qdb <- paste0(DBI::dbQuoteIdentifier(conn, database), ".")
    }
    query <- paste(
      sprintf(
        "CREATE TABLE %s (",
        paste0(qdb, qname)
      ),
      paste(fields, collapse = ",\n"),
      ") ENGINE =",
      engine
    )

    DBI::dbSendQuery(conn, query)
    return(invisible(TRUE))
  }
)

###############################################################################@
## dbAppendTable ----
#' Insert rows into a table
#'
#' @param conn a ClickHouseHTTPConnection object created
#' with [`dbConnect()`][ClickHouseHTTPDriver-class]
#' @param name the table name
#' @param value a data.frame
#' @param database the database to consider. If NA (default), the default
#' database or  the one in use in the session (if a session is defined).
#' @param row.names unsupported parameter (add for compatibility reason)
#' @param ... Other parameters passed on to
#' [dbSendQuery()][dbSendQuery,ClickHouseHTTPConnection,character-method]
#' (e.g. `settings`, `query_id`, `curl_options`)
#'
#' @return The number of rows written, invisibly.
#'
#' @rdname ClickHouseHTTPConnection-class
#'
setMethod(
  "dbAppendTable",
  "ClickHouseHTTPConnection",
  function(
    conn,
    name,
    value,
    database = NA,
    ...,
    row.names = NULL
  ) {
    qname <- DBI::dbQuoteIdentifier(conn, name)
    if (is.na(database)) {
      qdb <- ""
    } else {
      qdb <- paste0(DBI::dbQuoteIdentifier(conn, database), ".")
    }
    tmpf <- tempfile()
    on.exit(file.remove(tmpf))
    arrow::write_ipc_file(value, tmpf)
    query <- sprintf("INSERT INTO %s FORMAT Arrow", paste0(qdb, qname))
    res <- DBI::dbSendQuery(conn = conn, statement = query, file = tmpf, ...)
    return(invisible(DBI::dbGetRowsAffected(res)))
  }
)

###############################################################################@
## dbWriteTable ----
#' Write a table in ClickHouse
#'
#' @param conn a ClickHouseHTTPConnection object created
#' with [`dbConnect()`][ClickHouseHTTPDriver-class]
#' @param name the name of the table to create
#' @param value a data.frame
#' @param database the database to consider. If NA (default), the default
#' database or  the one in use in the session (if a session is defined).
#' @param overwrite if TRUE and if a table with the same name exists,
#' then it is deleted before creating the new one (default: FALSE)
#' @param append if TRUE, the values are added to the database table if
#' it exists (default: FALSE).
#' @param engine the ClickHouse table engine as described in ClickHouse
#' [documentation](https://clickhouse.com/docs/en/engines/table-engines/).
#' Examples:
#' - `"TinyLog"` (default)
#' - `"MergeTree() ORDER BY (expr)"`
#' (expr generally correspond to fields separated by ",")
#' @param ... Other parameters passed on to
#' [dbSendQuery()][dbSendQuery,ClickHouseHTTPConnection,character-method]
#' when inserting the values (e.g. `settings`, `query_id`, `curl_options`)
#'
#' @return TRUE; called for side effects
#'
#' @example supp/examples/global-example.R
#'
#' @rdname ClickHouseHTTPConnection-class
#'
#' @export
#'
setMethod(
  "dbWriteTable",
  "ClickHouseHTTPConnection",
  function(
    conn,
    name,
    value,
    database = NA,
    overwrite = FALSE,
    append = FALSE,
    engine = "TinyLog",
    ...
  ) {
    if (overwrite && append) {
      stop("overwrite and append cannot be both TRUE")
    }
    if (!append) {
      cdef <- unlist(lapply(
        value,
        function(x) {
          type <- DBI::dbDataType(conn, x)
          if (any(is.na(x))) {
            type <- sprintf("Nullable(%s)", type)
          }
          return(type)
        }
      ))
      fields <- paste(DBI::dbQuoteIdentifier(conn, names(cdef)), cdef)
      DBI::dbCreateTable(
        conn = conn,
        name = name,
        database = database,
        fields = fields,
        engine = engine,
        overwrite = overwrite
      )
    }
    toRet <- DBI::dbAppendTable(
      conn = conn,
      name = name,
      database = database,
      value = value,
      ...
    )
    return(invisible(toRet))
  }
)

###############################################################################@
## ch_wait_query ----
#' Wait for the end of a ClickHouse query
#'
#' Returns when no query with the provided `query_id` is running in
#' ClickHouse for the user of the connection. It is intended to be called
#' after a query sent with a `query_id`
#' (see [dbSendQuery()][dbSendQuery,ClickHouseHTTPConnection,character-method])
#' failed on the client side (e.g. timeout, connection lost): in such a case
#' ClickHouse may keep running the query, and the state of the database
#' should not be examined or modified before the query has ended.
#'
#' @param conn a ClickHouseHTTPConnection object created
#' with [`dbConnect()`][ClickHouseHTTPDriver-class]
#' @param query_id a single character value: the identifier of the query to
#' wait for
#' @param max_wait the maximum time to wait in seconds
#' (default: `7 * 24 * 3600`, 7 days). If the query is still running after
#' this time, an error is raised (ClickHouse error code 216:
#' `QUERY_WITH_SAME_ID_IS_ALREADY_RUNNING`).
#'
#' @details The function sends a trivial query (`SELECT 1`) with the same
#' `query_id` and the ClickHouse settings `replace_running_query = 1` and
#' `replace_running_query_max_wait_ms`. ClickHouse then runs this new query
#' only when the former one is gone:
#'
#' - **ClickHouse is asked to cancel the running query**, but the query may
#' also finish normally instead. Therefore, the function tells nothing about
#' the outcome of the query: **the caller has to check what was actually
#' written** (e.g. by counting the rows of the table).
#' - If no query with this identifier is running, or if the identifier was
#' never used, the function returns immediately.
#' - The mechanism does not require any privilege on system tables,
#' but it only applies to the queries of the user of the connection, and this
#' user must be allowed to change settings (it is not the case with
#' `readonly = 1`).
#'
#' The request is sent outside the session of the connection (a session runs
#' one query at a time, and the query to wait for may be running in it),
#' and curl is configured not to abort it when it stays silent for a
#' long time: the `low_speed_time` and `low_speed_limit` curl options of the
#' connection are ignored. The other `curl_options` of the connection apply:
#' for example, a `timeout` set at the connection level also limits the wait.
#'
#' @return `invisible(TRUE)` when no query with this identifier is running
#' anymore. An error is raised otherwise.
#'
#' @seealso [dbSendQuery()][dbSendQuery,ClickHouseHTTPConnection,character-method]
#'
#' @example supp/examples/long-queries-example.R
#'
#' @export
#'
ch_wait_query <- function(conn, query_id, max_wait = 7 * 24 * 3600) {
  stopifnot(
    inherits(conn, "ClickHouseHTTPConnection"),
    is.character(query_id),
    length(query_id) == 1,
    !is.na(query_id),
    nzchar(query_id),
    is.numeric(max_wait),
    length(max_wait) == 1,
    !is.na(max_wait),
    max_wait >= 0
  )
  ## Waiting is silent by design: the low-speed limit is always disabled,
  ## even when one is set for the connection. Keep-alive options of the
  ## connection are kept.
  curl_options <- .long_query_curl_options()
  curl_options <- curl_options[
    !names(curl_options) %in% names(conn@curl_options) |
      names(curl_options) %in% c("low_speed_time", "low_speed_limit")
  ]
  r <- .send_query(
    dbc = conn,
    query = "SELECT 1",
    settings = .merge_settings(
      conn@settings,
      list(
        replace_running_query = 1L,
        replace_running_query_max_wait_ms = ceiling(max_wait * 1000)
      ),
      query_id = query_id
    ),
    curl_options = curl_options,
    use_session = FALSE
  )
  v <- .query_success(r)
  if (!v) {
    stop(attr(v, "m"))
  }
  return(invisible(TRUE))
}

###############################################################################@
## Helpers ----

.build_http_req <- function(
  host,
  port,
  https,
  host_path,
  session,
  session_timeout = NA,
  settings,
  query = ""
) {
  use_session <- !is.na(session)
  if (use_session) {
    to_ret <- sprintf(
      "%s://%s:%s/%s?session_id=%s&session_check=%s%s%s%s",
      ifelse(https, "https", "http"),
      host,
      port,
      ifelse(is.na(host_path), "", paste0(host_path, "/")),
      session,
      as.integer(is.na(session_timeout)),
      ifelse(
        is.na(session_timeout),
        "",
        sprintf("&session_timeout=%s", as.integer(session_timeout))
      ),
      ifelse(
        settings == "",
        "",
        paste0("&", settings)
      ),
      ifelse(
        is.na(query) || query == "",
        "",
        sprintf("&query=%s", .url_encode(query))
      )
    )
  } else {
    to_ret <- sprintf(
      "%s://%s:%s/%s%s%s",
      ifelse(https, "https", "http"),
      host,
      port,
      ifelse(is.na(host_path), "", paste0(host_path, "/")),
      ifelse(
        settings == "",
        "",
        paste0("?", settings)
      ),
      ifelse(
        is.na(query) || query == "",
        "",
        sprintf(
          "%squery=%s",
          ifelse(
            settings == "",
            "?",
            "&"
          ),
          .url_encode(query)
        )
      )
    )
  }
  return(to_ret)
}

## Encode a value for a URL: reserved characters are encoded and nothing is
## assumed about the value being already encoded.
.url_encode <- function(x) {
  vapply(
    as.character(x),
    utils::URLencode,
    character(1),
    reserved = TRUE,
    repeated = TRUE,
    USE.NAMES = FALSE
  )
}

## Curl options disabling the abort of silent requests ("Operation too slow")
## and enabling TCP keep-alive to detect dead connections.
.long_query_curl_options <- function() {
  list(
    low_speed_time = 0L,
    low_speed_limit = 0L,
    tcp_keepalive = 1L,
    tcp_keepidle = 60L,
    tcp_keepintvl = 60L
  )
}

.check_named_list <- function(x, what) {
  if (
    !is.list(x) ||
      (length(x) > 0 &&
        (is.null(names(x)) || any(is.na(names(x))) || any(names(x) == "")))
  ) {
    stop(sprintf("%s must be a named list", what))
  }
  if (anyDuplicated(names(x))) {
    stop(sprintf("Names of %s must be unique", what))
  }
  invisible(x)
}

## Merge the settings of a connection (one string: "n1=v1&n2=v2") with
## settings provided for one query (named list). Query settings take
## precedence. The names and values of the query settings are URL-encoded;
## the connection settings are left as they are.
.merge_settings <- function(conn_settings, settings = list(), query_id = NULL) {
  .check_named_list(settings, "settings")
  if (!is.null(query_id)) {
    if (!is.character(query_id) || length(query_id) != 1 || is.na(query_id)) {
      stop("query_id must be a single character value")
    }
    settings$query_id <- query_id
  }
  if (length(settings) == 0) {
    return(conn_settings)
  }
  values <- vapply(
    settings,
    function(x) {
      if (
        length(x) != 1 ||
          is.na(x) ||
          !(is.character(x) || is.numeric(x) || is.logical(x))
      ) {
        stop(
          "Each setting must be a single non-missing ",
          "character, numeric or logical value"
        )
      }
      if (is.logical(x)) {
        x <- as.integer(x)
      }
      if (is.numeric(x)) {
        x <- format(x, scientific = FALSE, trim = TRUE, digits = 15)
      }
      as.character(x)
    },
    character(1)
  )
  q_names <- .url_encode(names(settings))
  kept <- character(0)
  if (length(conn_settings) == 1 && !is.na(conn_settings)) {
    kept <- strsplit(conn_settings, "&", fixed = TRUE)[[1]]
    kept <- kept[!sub("=.*$", "", kept) %in% c(names(settings), q_names)]
  }
  paste(
    c(kept, paste(q_names, .url_encode(values), sep = "=")),
    collapse = "&"
  )
}

## Curl options of a request, in increasing order of priority: options
## managed by the connection parameters, defaults for file uploads,
## curl_options of the connection, curl_options of the query.
.merge_curl_options <- function(dbc, curl_options = list(), file = NA) {
  .check_named_list(curl_options, "curl_options")
  to_ret <- list(ssl_verifypeer = as.integer(dbc@ssl_verifypeer))
  if (dbc@reset_handle) {
    to_ret$fresh_connect <- TRUE
  }
  if (!is.na(file)) {
    to_ret <- utils::modifyList(to_ret, .long_query_curl_options())
  }
  for (opts in list(dbc@curl_options, curl_options)) {
    to_ret[names(opts)] <- opts
  }
  return(to_ret)
}

## Build the HTTP request without performing it
.build_request <- function(
  dbc,
  query,
  file = NA,
  session_timeout = NA,
  settings = dbc@settings,
  curl_options = list(),
  use_session = TRUE
) {
  stopifnot(
    is.logical(use_session),
    length(use_session) == 1,
    !is.na(use_session)
  )
  if (is.na(file)) {
    qbody <- query
    query <- ""
  }

  ## Add authentication headers ----
  qheaders <- list(
    'X-ClickHouse-User' = dbc@user,
    'X-ClickHouse-Key' = dbc@password()
  )
  ## Add other headers ----
  qheaders <- c(qheaders, dbc@extended_headers)

  url <- .build_http_req(
    host = dbc@host,
    port = dbc@port,
    https = dbc@https,
    host_path = dbc@host_path,
    session = if (use_session) dbc@session else as.character(NA),
    session_timeout = session_timeout,
    settings = settings,
    query = query
  )

  req <- do.call(
    httr2::req_headers,
    c(list(httr2::request(url)), qheaders)
  )
  req <- do.call(
    httr2::req_options,
    c(
      list(req),
      .merge_curl_options(dbc, curl_options = curl_options, file = file)
    )
  ) |>
    httr2::req_error(is_error = \(r) FALSE)

  if (!is.na(file)) {
    req <- httr2::req_body_file(req, path = file)
  } else {
    req <- httr2::req_body_raw(req, body = qbody)
  }
  return(req)
}

.send_query <- function(
  dbc,
  query,
  file = NA,
  session_timeout = NA,
  settings = dbc@settings,
  curl_options = list(),
  use_session = TRUE
) {
  req <- .build_request(
    dbc = dbc,
    query = query,
    file = file,
    session_timeout = session_timeout,
    settings = settings,
    curl_options = curl_options,
    use_session = use_session
  )
  httr2::req_perform(req)
}

.query_success <- function(r) {
  exc <- httr2::resp_header(r, "x-clickhouse-exception-code")
  if (httr2::resp_status(r) >= 300 || !is.null(exc)) {
    if (!is.null(exc)) {
      m <- rawToChar(httr2::resp_body_raw(r))
    } else {
      m <- sprintf(
        "Connection error. Status code: %s",
        httr2::resp_status(r)
      )
    }
    toRet <- FALSE
    attr(toRet, "m") <- m
  } else {
    toRet <- TRUE
  }
  return(toRet)
}

.check_db_session <- function(
  dbc,
  session_timeout = NA
) {
  r <- .send_query(
    dbc = dbc,
    query = "SELECT currentUser() as user",
    session_timeout = session_timeout
  )
  toRet <- .query_success(r)
  if (toRet) {
    attr(toRet, "user") <- sub("\n$", "", rawToChar(httr2::resp_body_raw(r)))
  }
  return(toRet)
}
