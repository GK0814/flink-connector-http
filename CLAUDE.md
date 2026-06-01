# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Build & Test Commands

```bash
# Build the project (compiles + packages shaded JAR)
mvn clean package

# Compile only (skip tests and shading)
mvn clean compile

# Run tests
mvn test

# Run a single test class
mvn test -Dtest=TestClassName

# Skip tests during build
mvn package -DskipTests

# Install to local Maven repo
mvn clean install

# Generate source JAR
mvn source:jar
```

## Project Overview

A Flink 1.19.2 connector that reads from and writes to HTTP endpoints as Flink Table API sources/sinks (Java 11, Maven).

**Two connectors in one JAR:**
- **Sink (identifier `http`)**: Writes Flink `RowData` as JSON to HTTP endpoints. Supports batching, retry, body templating (`${columnName}`), and configurable headers/params.
- **Source (identifier `http-plus`)**: Polls HTTP endpoints and parses JSON responses into Flink `RowData`. Supports polling interval, multiple parse modes, JSONPath data extraction, and single-execution mode.

## Architecture

### Package: `org.apache.flink.connector.http`

| Class | Role |
|---|---|
| `HttpConnectorOptions` | All `ConfigOption` definitions (URL, method, headers, retry, batching, JSONPath paths, parse modes, etc.) |
| `HttpDynamicTableSourceFactory` | Factory (SPI) for source connector — identifier `"http-plus"` |
| `HttpDynamicTableSinkFactory` | Factory (SPI) for sink connector — identifier `"http"` |
| `HttpDynamicTableSource` | `ScanTableSource` wrapper, creates `HttpSourceFunction` |
| `HttpDynamicTableSink` | `DynamicTableSink` wrapper, creates `HttpSinkFunction` |
| `HttpSourceFunction` | `RichSourceFunction<RowData>` — main source logic |
| `HttpSinkFunction` | `RichSinkFunction<RowData>` — main sink logic with batching |
| `HttpHeaderUtils` | Header parsing from JSON, header building from config, setting on HTTP requests |
| `HttpParamUtils` | URL query param parsing from JSON, URL building, body template substitution |

### SPI Registration

`src/main/resources/META-INF/services/org.apache.flink.table.factories.Factory` registers both factory classes so Flink discovers them automatically.

### Key Design Decisions

- **Shaded JAR**: Dependencies (Jackson, JsonPath, HttpClient) are relocated to `org.apache.flink.connector.http.shaded.*` to avoid classpath conflicts.
- **Source parse modes**: Configurable via `parse.mode` option — `default` (tries JsonPath then flatten then legacy), `flatten` (key-value pair expansion), `jsonpath` (structured JSONPath), `legacy` (simple JSON field mapping).
- **Two execution modes**: `execution.mode=streaming` (continuous polling) or `single` (one request then stops).
- **Response validation**: Configurable JSONPath expressions for success code checking (`success.code.path`, `success.code.value`, `error.msg.path`).
- **Sink batching**: Records are batched by size (`batch-size`) or time (`batch-interval`), with retry support.
- **No tests exist yet** — the `src/test/` directory is empty.

### Response Handling Pipeline (Source)

```
HTTP response body
  → executeHttpRequest (retry loop)
  → parseResponse (router: streaming vs regular based on size/parse.mode)
    → parseResponseRegular (JsonPath-based: List→map entries or Map→single row)
    → parseFlattenedResponse (key-value pair extraction for dynamic schemas)
    → parseResponseLegacy (simple field-by-field JSON mapping, fallback)
    → parseResponseStreamingJsonPath / parseResponseStreamingFlatten (large JSON)
  → RowData collection → ctx.collect()
```
