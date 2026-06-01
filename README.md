# flink-connector-http

一个基于 Flink 1.19.2 Table API 的 HTTP 连接器，用于从 HTTP 接口读取数据并写入 Doris 等目标端。

## 架构概览

一个 JAR 包含两个连接器：

| 标识符 | 类型 | 说明 |
|---|---|---|
| `http` | Sink | 将 Flink RowData 转为 JSON 写入 HTTP 端点 |
| `http-plus` | Source | 轮询 HTTP 端点，解析 JSON 响应为 Flink RowData |

数据流向：`HTTP API → http-plus Source → Flink 算子 → http Sink / Doris Connector`

## 构建

```bash
# 编译 + 打包 shaded JAR
mvn clean package -DskipTests

# 产物位于 target/flink-connector-http-<version>-shaded.jar
# 将 shaded JAR 放入 Flink 的 lib/ 目录
```

## http-plus Source 连接器使用说明

### 基本 SQL 语法

```sql
CREATE TABLE source_table (
    -- 字段必须与 API 返回 JSON 的 key 名称一致
    field_name STRING,
    ...
) WITH (
    'connector' = 'http-plus',
    'url' = 'https://api.example.com/data',
    'method' = 'GET',

    -- 数据路径（必填）
    'data.path' = '$.data',

    -- 解析模式
    'parse.mode' = 'jsonpath',

    -- 执行模式
    'execution.mode' = 'single',

    -- 其他配置...
);
```

### 配置参数

#### 基础参数

| 参数 | 必填 | 默认值 | 说明 |
|---|---|---|---|
| `url` | **是** | - | HTTP 请求地址 |
| `method` | 否 | `GET` | HTTP 方法：GET / POST / PUT / DELETE |
| `body` | 否 | - | POST/PUT 请求体（静态 JSON） |
| `headers` | 否 | - | 请求头，JSON 格式，如 `{"Authorization": "Bearer xxx"}` |
| `params` | 否 | - | URL 查询参数，JSON 格式，如 `{"page": "1", "limit": "100"}` |

#### 数据解析参数

| 参数 | 必填 | 默认值 | 说明 |
|---|---|---|---|
| `data.path` | 是 | `$` | JSONPath 表达式，指向数据数组。例如 `$.data`、`$.data[*]`、`$.result.items` |
| `parse.mode` | 否 | `default` | 解析模式：`jsonpath` / `flatten` / `legacy` / `default` |
| `streaming.parse` | 否 | `false` | 是否启用流式解析。处理大 JSON（>10MB）时建议设为 `true` |

**parse.mode 说明**：

- `jsonpath` — 按字段名映射。API 返回固定结构时使用。字段名必须与表定义匹配。
- `flatten` — 键值对展开。适合字段名和数量不固定的动态结构。配合 `flatten.max-pairs-per-row` 使用。
- `legacy` — 简单 JSON 字段映射。回退模式。
- `default` — 依次尝试 jsonpath → flatten → legacy（非流式路径下）。

#### 流式解析（处理超大 JSON）

当 API 返回数据量超过百 MB 时，开启流式解析可大幅减少内存占用（内存 = 单行数据大小，而非整个响应体）。

```sql
WITH (
    'streaming.parse' = 'true',
    'data.path' = '$.data',       -- 必须指向一个 JSON 数组
    'parse.mode' = 'jsonpath'     -- 流式下支持 jsonpath/flatten/legacy
)
```

**工作原理**：HTTP 响应以 InputStream 形式直接送入 Jackson 流式解析器，逐 token 遍历找到数据数组位置，然后逐元素读取、转换、collect。全程不缓冲整个响应体。

**注意**：
- `streaming.parse=true` 时，`data.path` 必须指向 JSON 数组（`[...]`）
- 流式路径下 `default` 模式等同于 `jsonpath`（不做 fallback）
- `streaming.parse=false`（默认）时走原有路径：完整读入 String 后再解析

#### 执行模式

| 参数 | 必填 | 默认值 | 说明 |
|---|---|---|---|
| `execution.mode` | 否 | `single` | `single`：单次执行，请求一次即结束；`streaming`：持续轮询 |
| `interval` | 否 | `5000` | 轮询间隔（毫秒），仅 `execution.mode=streaming` 时生效 |

```sql
-- 单次执行（默认）：请求一次，处理完即结束
WITH ('execution.mode' = 'single')

-- 轮询执行：每隔 interval 毫秒请求一次
WITH ('execution.mode' = 'streaming', 'interval' = '30000')
```

#### 响应校验参数

| 参数 | 必填 | 默认值 | 说明 |
|---|---|---|---|
| `success.code.path` | 否 | `$.code` | 响应码的 JSONPath 路径 |
| `success.code.value` | 否 | `0` | 期望的成功响应码 |
| `error.msg.path` | 否 | `$.msg` | 错误信息字段的 JSONPath 路径 |

校验流程：解析响应 → 按 `success.code.path` 提取状态码 → 与 `success.code.value` 比对 → 不匹配则抛异常终止任务。

#### 重试与超时

| 参数 | 必填 | 默认值 | 说明 |
|---|---|---|---|
| `retry.max-attempts` | 否 | `3` | 最大重试次数 |
| `retry.delay` | 否 | `1000` | 重试间隔（毫秒） |
| `connect-timeout` | 否 | `5000` | 连接超时（毫秒） |
| `socket-timeout` | 否 | `10000` | Socket 超时（毫秒） |

#### Flatten 模式专用参数

| 参数 | 必填 | 默认值 | 说明 |
|---|---|---|---|
| `flatten.max-pairs-per-row` | 否 | `2` | 每行最大键值对数 |
| `flatten.key-column-pattern` | 否 | `key_%d` | 键名列命名模式 |
| `flatten.value-column-pattern` | 否 | `value_%d` | 值列命名模式 |

### 完整示例

#### 示例 1：单次查询，写入 Doris

```sql
-- 源表：从 API 读取数据
CREATE TABLE http_source (
    clock STRING,
    id    BIGINT,
    name  STRING,
    val   DOUBLE
) WITH (
    'connector' = 'http-plus',
    'url' = 'http://api.example.com/tagService/batchListByEnName',
    'method' = 'POST',
    'headers' = '{"Content-Type": "application/json"}',
    'body' = '["tag1", "tag2", "tag3"]',
    'params' = '{"startTime":"1775707200000","endTime":"1776312000000"}',

    'parse.mode' = 'jsonpath',
    'data.path' = '$.data',
    'success.code.path' = '$.code',
    'success.code.value' = '0',
    'error.msg.path' = '$.msg',

    'execution.mode' = 'single',
    'streaming.parse' = 'true'
);

-- 目标表：Doris
CREATE TABLE doris_sink (
    clock TIMESTAMP,
    name  STRING,
    val   DECIMAL(38,15)
) WITH (
    'connector' = 'doris',
    'fenodes' = 'host:8030',
    'username' = 'user',
    'password' = 'pass',
    'table.identifier' = 'db.table',
    'sink.label-prefix' = 'my_job'
);

-- 执行写入
INSERT INTO doris_sink
SELECT CAST(clock AS TIMESTAMP(0)), name, CAST(val AS DECIMAL(38,15))
FROM http_source;
```

#### 示例 2：轮询模式

```sql
WITH (
    'execution.mode' = 'streaming',
    'interval' = '60000'   -- 每分钟拉取一次
)
```

#### 示例 3：Flatten 模式（动态键值对）

```sql
CREATE TABLE http_source (
    key_0  STRING,
    value_0 STRING,
    key_1  STRING,
    value_1 STRING
) WITH (
    'connector' = 'http-plus',
    'url' = '...',
    'parse.mode' = 'flatten',
    'flatten.max-pairs-per-row' = '2',
    'data.path' = '$.data'
);
```

### 常见问题

**Q: 响应体很大，作业 OOM 怎么办？**

开启流式解析：`'streaming.parse' = 'true'`。内存占用将从"整个响应体大小"降为"单行数据大小"。

**Q: 作业直接 finished，没有数据写入？**

- 在 TaskManager 日志中搜索 `HTTP Source 发生错误`，查看异常栈
- 检查 API 是否返回了预期的 data 字段（有时 API 会在响应体过大时省略 data）
- 确认 `success.code.path` 和 `success.code.value` 配置正确

**Q: 表字段和 API 返回字段名不一致怎么办？**

在 INSERT 时用 SELECT 做映射即可：

```sql
INSERT INTO target
SELECT api_field_name AS table_column_name, ...
FROM source;
```

**Q: 可以直接关闭 SSL 证书校验吗？**

当前版本不提供此配置项。可通过自定义 HttpClientBuilder 实现，或确保 API 使用可信证书。

## http Sink 连接器

Sink 连接器将 Flink 数据以 JSON 格式写入 HTTP 端点。

### SQL 示例

```sql
CREATE TABLE http_sink (
    id   INT,
    name STRING,
    age  INT
) WITH (
    'connector' = 'http',
    'url' = 'https://api.example.com/submit',
    'method' = 'POST',
    'headers' = '{"Authorization": "Bearer token"}',

    -- 批处理
    'batch-size' = '100',
    'batch-interval' = '5000',

    -- 重试
    'retry.max-attempts' = '3',
    'retry.delay' = '1000'
);
```

### Sink 参数

| 参数 | 必填 | 默认值 | 说明 |
|---|---|---|---|
| `url` | **是** | - | HTTP 请求地址 |
| `method` | 否 | `POST` | HTTP 方法 |
| `body` | 否 | - | 静态请求体 |
| `body-template` | 否 | - | 模板，用 `${columnName}` 占位 |
| `body.use-row-data` | 否 | `true` | 使用行数据作为请求体 |
| `batch-size` | 否 | `1` | 每批记录数 |
| `batch-interval` | 否 | `1000` | 批处理间隔（毫秒） |
| `headers` | 否 | - | 请求头，JSON 格式 |
| `content-type` | 否 | `application/json` | Content-Type 头 |
| `authorization` | 否 | - | Authorization 头 |
| `user-agent` | 否 | `Flink-HTTP-Connector/1.0` | User-Agent 头 |
| `params` | 否 | - | URL 查询参数，JSON 格式 |

## 构建说明

```bash
# 全量构建（编译 + 测试 + 打包）
mvn clean package

# 跳过测试
mvn clean package -DskipTests

# 安装到本地仓库
mvn clean install

# 生成源码 JAR
mvn source:jar
```

**依赖**：Flink 1.19.2（provided），Jackson 2.15.3，JsonPath 2.8.0，Apache HttpClient 4.5.14

**JAR 冲突说明**：构建时会使用 maven-shade-plugin 将 Jackson、JsonPath、HttpClient 等依赖重命名打包到 `org.apache.flink.connector.http.shaded.*` 包下，避免与 Flink 集群自带的版本冲突。
