package org.apache.flink.connector.http;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;

public class HttpConnectorOptions {
    public static final ConfigOption<String> URL = ConfigOptions.key("url").stringType().noDefaultValue().withDescription("The HTTP URL to connect to");
    public static final ConfigOption<String> METHOD = ConfigOptions.key("method").stringType().defaultValue("GET").withDescription("HTTP method (GET, POST, PUT, DELETE)");
    public static final ConfigOption<String> BODY = ConfigOptions.key("body").stringType().noDefaultValue().withDescription("HTTP request body for POST/PUT requests, can be static JSON");
    public static final ConfigOption<String> PARAMS = ConfigOptions.key("params").stringType().noDefaultValue().withDescription("HTTP request parameters in JSON format, e.g.: {\"page\": \"1\", \"limit\": \"100\"}");
    public static final ConfigOption<String> BODY_TEMPLATE = ConfigOptions.key("body-template").stringType().noDefaultValue().withDescription("Request body template for sink, using ${columnName} placeholders");
    public static final ConfigOption<Boolean> BODY_USE_ROW_DATA = ConfigOptions.key("body.use-row-data").booleanType().defaultValue(true).withDescription("Whether to use row data as request body for sink (true) or use static body (false)");
    public static final ConfigOption<Integer> RETRY_MAX_ATTEMPTS = ConfigOptions.key("retry.max-attempts").intType().defaultValue(3).withDescription("Maximum number of retry attempts");
    public static final ConfigOption<Long> RETRY_DELAY = ConfigOptions.key("retry.delay").longType().defaultValue(1000L).withDescription("Delay between retries in milliseconds");
    public static final ConfigOption<Long> INTERVAL = ConfigOptions.key("interval").longType().defaultValue(5000L).withDescription("Interval between HTTP requests in milliseconds (for source)");
    public static final ConfigOption<Integer> CONNECT_TIMEOUT = ConfigOptions.key("connect-timeout").intType().defaultValue(5000).withDescription("Connection timeout in milliseconds");
    public static final ConfigOption<Integer> SOCKET_TIMEOUT = ConfigOptions.key("socket-timeout").intType().defaultValue(10000).withDescription("Socket timeout in milliseconds");
    public static final ConfigOption<String> HEADERS = ConfigOptions.key("headers").stringType().noDefaultValue().withDescription("HTTP headers in JSON format, e.g.: {\"Authorization\": \"Bearer token\", \"Content-Type\": \"application/json\"}");
    public static final ConfigOption<String> CONTENT_TYPE = ConfigOptions.key("content-type").stringType().defaultValue("application/json").withDescription("Content-Type header");
    public static final ConfigOption<String> AUTHORIZATION = ConfigOptions.key("authorization").stringType().noDefaultValue().withDescription("Authorization header");
    public static final ConfigOption<String> USER_AGENT = ConfigOptions.key("user-agent").stringType().defaultValue("Flink-HTTP-Connector/1.0").withDescription("User-Agent header");
    public static final ConfigOption<String> FORMAT = ConfigOptions.key("format").stringType().defaultValue("json").withDescription("Data format (json)");
    public static final ConfigOption<Integer> BATCH_SIZE = ConfigOptions.key("batch-size").intType().defaultValue(1).withDescription("Batch size for sink (number of records per request)");
    public static final ConfigOption<Long> BATCH_INTERVAL = ConfigOptions.key("batch-interval").longType().defaultValue(1000L).withDescription("Batch interval for sink in milliseconds");
    // 新增：数据提取路径
    public static final ConfigOption<String> DATA_PATH =
            ConfigOptions.key("data.path")
                    .stringType()
                    .defaultValue("$")  // 默认根节点
                    .withDescription("JSONPath expression to extract data, e.g. '$.data[*]' for array or '$.data' for object");

    // 新增：响应码检查路径
    public static final ConfigOption<String> SUCCESS_CODE_PATH =
            ConfigOptions.key("success.code.path")
                    .stringType()
                    .defaultValue("$.code")  // 默认检查 code 字段
                    .withDescription("JSONPath to check success code");

    // 新增：成功响应码值
    public static final ConfigOption<Integer> SUCCESS_CODE_VALUE =
            ConfigOptions.key("success.code.value")
                    .intType()
                    .defaultValue(0)
                    .withDescription("Expected success code value");

    // 新增：错误信息路径
    public static final ConfigOption<String> ERROR_MSG_PATH =
            ConfigOptions.key("error.msg.path")
                    .stringType()
                    .defaultValue("$.msg")
                    .withDescription("JSONPath to extract error message");

    public static final ConfigOption<String> PARSE_MODE =
            ConfigOptions.key("parse.mode")
                    .stringType()
                    .defaultValue("default")
                    .withDescription("解析模式: default, flatten, jsonpath, legacy");

    public static final ConfigOption<Integer> MAX_PAIRS_PER_ROW =
            ConfigOptions.key("flatten.max-pairs-per-row")
                    .intType()
                    .defaultValue(2)
                    .withDescription("每行最大键值对数");

    public static final ConfigOption<String> KEY_COLUMN_PATTERN =
            ConfigOptions.key("flatten.key-column-pattern")
                    .stringType()
                    .defaultValue("key_%d")
                    .withDescription("键名列命名模式，%d替换为序号");

    public static final ConfigOption<String> VALUE_COLUMN_PATTERN =
            ConfigOptions.key("flatten.value-column-pattern")
                    .stringType()
                    .defaultValue("value_%d")
                    .withDescription("键值列命名模式，%d替换为序号");
    // 1. 执行模式配置
    public static final ConfigOption<String> EXECUTION_MODE =
            ConfigOptions.key("execution.mode")
                    .stringType()
                    .defaultValue("single")  // streaming: 轮询模式, single: 单次执行
                    .withDescription("执行模式: streaming(持续轮询), single(单次执行)");

    // 2. 流式JSON解析开关
    public static final ConfigOption<Boolean> STREAMING_PARSE =
            ConfigOptions.key("streaming.parse")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription("是否启用流式JSON解析（处理大JSON）");
}
