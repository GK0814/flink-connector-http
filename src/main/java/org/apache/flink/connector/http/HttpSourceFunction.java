package org.apache.flink.connector.http;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.InputStream;
import java.util.*;
import java.util.concurrent.TimeUnit;

import com.jayway.jsonpath.DocumentContext;
import com.jayway.jsonpath.JsonPath;
import com.jayway.jsonpath.PathNotFoundException;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.http.HttpResponse;
import org.apache.http.client.HttpClient;
import org.apache.http.client.methods.HttpDelete;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.client.methods.HttpPut;
import org.apache.http.client.methods.HttpRequestBase;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.HttpClientBuilder;
import org.apache.http.util.EntityUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class HttpSourceFunction extends RichSourceFunction<RowData> {
    private static final Logger LOG = LoggerFactory.getLogger(HttpSourceFunction.class);
    private static final ObjectMapper mapper = new ObjectMapper();
    private final ReadableConfig config;
    private final RowType rowType;
    private volatile boolean isRunning = true;
    private volatile boolean hasExecuted = false;  // 新增：单次执行标记

    public HttpSourceFunction(ReadableConfig config, RowType rowType) {
        this.config = config;
        this.rowType = rowType;
    }

    public void run(SourceFunction.SourceContext<RowData> ctx) throws Exception {
        String url = (String) this.config.get(HttpConnectorOptions.URL);
        String method = (String) this.config.get(HttpConnectorOptions.METHOD);
        String body = (String) this.config.get(HttpConnectorOptions.BODY);
        long interval = (Long) this.config.get(HttpConnectorOptions.INTERVAL);
        int maxRetries = (Integer) this.config.get(HttpConnectorOptions.RETRY_MAX_ATTEMPTS);
        long retryDelay = (Long) this.config.get(HttpConnectorOptions.RETRY_DELAY);
        int connectTimeout = (Integer) this.config.get(HttpConnectorOptions.CONNECT_TIMEOUT);
        int socketTimeout = (Integer) this.config.get(HttpConnectorOptions.SOCKET_TIMEOUT);
        Map<String, String> headers = HttpHeaderUtils.buildHeaders(this.config);
        Map<String, String> params = HttpParamUtils.parseParams((String) this.config.get(HttpConnectorOptions.PARAMS));

        // 获取新增的配置项,其它配置在各private方法中获取
        String dataPath = (String) this.config.get(HttpConnectorOptions.DATA_PATH);
        String executionMode = config.get(HttpConnectorOptions.EXECUTION_MODE);
        boolean streamingParse = config.get(HttpConnectorOptions.STREAMING_PARSE);
        // 判断是否为单次执行模式
        boolean isSingleExecution = "single".equalsIgnoreCase(executionMode);

        HttpClient client = HttpClientBuilder.create()
                .setConnectionTimeToLive((long) connectTimeout, TimeUnit.MILLISECONDS)
                .build();

        LOG.info("Starting HTTP source with URL: {}, method: {}, interval: {}ms, data path: {}",
                url, method, interval, dataPath);

        while (this.isRunning) {
            // 单次执行模式且已执行过，则退出
            if (isSingleExecution && hasExecuted) {
                LOG.info("单次执行已完成，停止Source");
                break;
            }
            try {
                long startTime = System.currentTimeMillis();

                if (streamingParse) {
                    // ================ 流式路径：不缓冲响应体，逐对象 collect ================
                    LOG.info("启用流式解析模式，从 HTTP InputStream 直接解析");
                    InputStream inputStream = executeHttpRequestStream(client, url, method, body, headers,
                            params, connectTimeout, socketTimeout, maxRetries, retryDelay);
                    try {
                        JsonParser parser = navigateToDataArray(inputStream, dataPath);
                        consumeStreaming(parser, ctx);
                    } finally {
                        inputStream.close();
                    }
                } else {
                    // ================ 现有路径：完整读入 String 后解析 ================
                    String response = executeHttpRequest(client, url, method, body, headers,
                            params, connectTimeout, socketTimeout, maxRetries, retryDelay);

                    LOG.info("HTTP响应接收完成，长度: {} 字节", response.length());

                    List<RowData> rowDataList = parseResponse(response);

                    // 发送数据
                    if (rowDataList != null && !rowDataList.isEmpty()) {
                        int sentCount = 0;
                        for (RowData rowData : rowDataList) {
                            if (rowData != null) {
                                synchronized (ctx.getCheckpointLock()) {
                                    ctx.collect(rowData);
                                    sentCount++;
                                }
                            }
                        }
                        LOG.info("成功发送 {} 条记录", sentCount);
                    } else {
                        LOG.warn("响应中没有解析到数据");
                    }
                }

                // 标记已执行
                hasExecuted = true;

                // ================ 执行模式处理 ================
                if (isSingleExecution) {
                    // 单次执行模式：执行完成，退出循环
                    LOG.info("单次执行完成，耗时 {} ms",
                            System.currentTimeMillis() - startTime);
                    break;
                } else {
                    // 轮询模式：等待interval后继续
                    LOG.debug("轮询模式，等待 {} ms 后继续", interval);
                    try {
                        Thread.sleep(interval);
                    } catch (InterruptedException e) {
                        LOG.info("HTTP Source 被中断");
                        Thread.currentThread().interrupt();
                        break;
                    }
                }

            } catch (Exception e) {
                LOG.error("HTTP Source 发生错误", e);

                // ================ 错误处理 ================
                if (isSingleExecution) {
                    // 单次执行模式下发生异常也退出
                    LOG.error("单次执行失败，停止任务");
                    break;
                } else {
                    // 轮询模式：发生异常也等待interval
                    try {
                        Thread.sleep(interval);
                    } catch (InterruptedException ie) {
                        LOG.info("错误等待期间被中断");
                        break;
                    }
                }
            }
        }

        LOG.info("HTTP Source 已停止");
    }

    private String executeHttpRequest(HttpClient client, String url, String method, String body, Map<String, String> headers, Map<String, String> params, int connectTimeout, int socketTimeout, int maxRetries, long retryDelay) throws Exception {
        int attempt = 0;

        while(attempt < maxRetries) {
            try {
                String finalUrl = this.buildFinalUrl(url, method, params);
                String finalBody = this.buildFinalBody(method, body);
                HttpRequestBase request = this.createHttpRequest(finalUrl, method, finalBody, headers);
                LOG.info("Executing HTTP {} request to: {}", method, finalUrl);
                if (finalBody != null && !finalBody.isEmpty()) {
                    LOG.info("Request body: {}", finalBody);
                }

                HttpResponse response = client.execute(request);
                String responseBody = EntityUtils.toString(response.getEntity());
                int statusCode = response.getStatusLine().getStatusCode();
                if (statusCode == 200) {
                    int responseLength = responseBody.length();

                    // 总是记录基本信息
                    LOG.info("HTTP请求成功，状态码: {}，响应长度: {} 字节", statusCode, responseLength);

                    // 只有在DEBUG级别且响应不太长时才记录完整内容
                    if (LOG.isDebugEnabled() && responseLength <= 4096) {  // 4KB
                        LOG.debug("响应内容: {}", responseBody);
                    } else if (LOG.isDebugEnabled()) {
                        // 响应太长，只记录摘要
                        LOG.debug("响应内容过长（{} 字节），显示前500字符: {}",
                                responseLength,
                                responseBody.substring(0, Math.min(500, responseLength)));
                    }

                    // 对于大数据响应，可以记录一些统计信息
                    if (responseLength > 1024 * 1024) {  // 超过1MB
                        int mbSize = responseLength / (1024 * 1024);
                        int prefixLength = Math.min(800, responseLength);
                        int suffixLength = Math.min(800, responseLength);

                        // 确保不会出现负数
                        int omittedChars = Math.max(0, responseLength - prefixLength - suffixLength);

                        LOG.info("大响应数据: {} MB ({} 字符)\n" +
                                        "════ 前{}字符 ════════════════\n" +
                                        "{}\n" +
                                        "════ 省略 {} 字符 ════════════\n" +
                                        "{}\n" +
                                        "════ 后{}字符 ════════════════",
                                mbSize, responseLength,
                                prefixLength,
                                responseBody.substring(0, prefixLength),
                                omittedChars,
                                responseLength > suffixLength ?
                                        responseBody.substring(responseLength - suffixLength) : "",
                                suffixLength);
                    }

                    return responseBody;
                }

                throw new RuntimeException("HTTP error: " + statusCode + " - " + response.getStatusLine().getReasonPhrase());
            } catch (Exception e) {
                ++attempt;
                if (attempt >= maxRetries) {
                    LOG.error("HTTP request failed after {} attempts", maxRetries, e);
                    throw e;
                }

                LOG.warn("HTTP request failed, retrying in {} ms (attempt {}/{})", new Object[]{retryDelay, attempt, maxRetries});
                Thread.sleep(retryDelay);
            }
        }

        throw new RuntimeException("Failed after " + maxRetries + " attempts");
    }

    private InputStream executeHttpRequestStream(HttpClient client, String url, String method, String body, Map<String, String> headers, Map<String, String> params, int connectTimeout, int socketTimeout, int maxRetries, long retryDelay) throws Exception {
        int attempt = 0;

        while(attempt < maxRetries) {
            try {
                String finalUrl = this.buildFinalUrl(url, method, params);
                String finalBody = this.buildFinalBody(method, body);
                HttpRequestBase request = this.createHttpRequest(finalUrl, method, finalBody, headers);
                LOG.info("Executing streaming HTTP {} request to: {}", method, finalUrl);

                HttpResponse response = client.execute(request);
                int statusCode = response.getStatusLine().getStatusCode();

                if (statusCode == 200) {
                    LOG.info("HTTP流式请求成功，开始读取响应流");
                    return response.getEntity().getContent();
                }

                // 非200响应：错误体通常很小，读 String 记录日志后再重试
                String errorBody = EntityUtils.toString(response.getEntity());
                throw new RuntimeException("HTTP error: " + statusCode + " - " + response.getStatusLine().getReasonPhrase() + ", body: " + errorBody);
            } catch (Exception e) {
                ++attempt;
                if (attempt >= maxRetries) {
                    LOG.error("Streaming HTTP request failed after {} attempts", maxRetries, e);
                    throw e;
                }

                LOG.warn("Streaming HTTP request failed, retrying in {} ms (attempt {}/{})", new Object[]{retryDelay, attempt, maxRetries});
                Thread.sleep(retryDelay);
            }
        }

        throw new RuntimeException("Failed after " + maxRetries + " attempts");
    }

    private String buildFinalUrl(String url, String method, Map<String, String> params) {
        if (params != null && !params.isEmpty()) {
            return "GET".equalsIgnoreCase(method) ? HttpParamUtils.buildUrlWithParams(url, params) : HttpParamUtils.buildUrlWithParams(url, params);
        } else {
            return url;
        }
    }

    private String buildFinalBody(String method, String configuredBody) {
        return ("POST".equalsIgnoreCase(method) || "PUT".equalsIgnoreCase(method)) && configuredBody != null && !configuredBody.trim().isEmpty() ? configuredBody : null;
    }

    private HttpRequestBase createHttpRequest(String url, String method, String body, Map<String, String> headers) {
        HttpRequestBase request;
        switch (method.toUpperCase()) {
            case "POST":
                HttpPost post = new HttpPost(url);
                if (body != null && !body.trim().isEmpty()) {
                    StringEntity entity = new StringEntity(body, "UTF-8");
                    post.setEntity(entity);
                    LOG.info("Set POST request body: {}", body);
                }

                request = post;
                break;
            case "PUT":
                HttpPut put = new HttpPut(url);
                if (body != null && !body.trim().isEmpty()) {
                    StringEntity entity = new StringEntity(body, "UTF-8");
                    put.setEntity(entity);
                    LOG.info("Set PUT request body: {}", body);
                }

                request = put;
                break;
            case "DELETE":
                request = new HttpDelete(url);
                break;
            case "GET":
            default:
                request = new HttpGet(url);
        }

        HttpHeaderUtils.setHeaders(request, headers);
        return request;
    }

    private List<RowData> parseResponse(String response) throws Exception {

        List<RowData> rowDataList = new ArrayList<>();

        if (response == null || response.trim().isEmpty()) {
            return rowDataList;
        }

        // 获取解析模式
        String parseMode = config.getOptional(HttpConnectorOptions.PARSE_MODE).orElse("default");
        boolean streamingParse = config.getOptional(HttpConnectorOptions.STREAMING_PARSE).orElse(false);

        LOG.debug("使用解析模式: {}, 流式解析: {}", parseMode, streamingParse);

        // ================ 智能选择解析方式 ================
        try {
            // 1. 如果启用流式解析且响应较大，优先使用流式
            if (streamingParse && response.length() > 1024 * 1024) { // 1MB阈值
                LOG.info("响应较大({} MB)，启用流式解析", response.length() / (1024 * 1024));

                switch (parseMode.toLowerCase()) {
                    case "jsonpath":
                        rowDataList = parseResponseStreamingJsonPath(response);
                        break;
                    case "flatten":
                        rowDataList = parseResponseStreamingFlatten(response);
                        break;
                    case "legacy":
                        // legacy模式不适合流式，回退
                        RowData singleRow = parseResponseLegacy(response);
                        if (singleRow != null) {
                            rowDataList.add(singleRow);
                        }
                        break;
                    case "default":
                    default:
                        // 默认先尝试JsonPath流式解析，不成功再尝试展平流式解析
                        rowDataList = parseResponseStreamingJsonPath(response);
                        if (rowDataList.isEmpty()) {
                            rowDataList = parseResponseStreamingFlatten(response);
                        }
                        break;
                }
            } else {
                // 2. 原有逻辑（小数据量或未启用流式）
                switch (parseMode.toLowerCase()) {
                    case "flatten":
                        rowDataList = parseFlattenedResponse(response);
                        break;
                    case "jsonpath":
                        rowDataList = parseResponseRegular(response);
                        break;
                    case "legacy":
                        RowData singleRow = parseResponseLegacy(response);
                        if (singleRow != null) {
                            rowDataList.add(singleRow);
                        }
                        break;
                    case "default":
                    default:
                        // 默认：先JsonPath，失败后展平，最后legacy
                        try {
                            rowDataList = parseResponseRegular(response);
                            if (rowDataList.isEmpty()) {
                                rowDataList = parseFlattenedResponse(response);
                            }
                        } catch (Exception e) {
                            LOG.debug("Regular parsing failed, trying flattened", e);
                            rowDataList = parseFlattenedResponse(response);
                        }
                        break;
                }
            }

            // 如果都没有数据，尝试legacy
            if (rowDataList.isEmpty()) {
                RowData legacyRow = parseResponseLegacy(response);
                if (legacyRow != null) {
                    rowDataList.add(legacyRow);
                }
            }

        } catch (Exception e) {
            LOG.error("Failed to parse response with mode: {}", parseMode, e);
        }

        return rowDataList;
    }

    private List<RowData> parseFlattenedResponse(String response) throws Exception {
        List<RowData> rowDataList = new ArrayList<>();

        if (response == null || response.trim().isEmpty()) {
            return rowDataList;
        }

        try {
            JsonNode rootNode = mapper.readTree(response);

            // 1. 检查响应状态
            if (!checkResponseSuccess(rootNode)) {
                return rowDataList;
            }

            // 2. 提取数据数组
            String dataPath = config.get(HttpConnectorOptions.DATA_PATH);
            JsonNode dataNode = getJsonNodeByPath(rootNode, dataPath);

            if (dataNode == null || !dataNode.isArray()) {
                LOG.warn("Data path '{}' does not point to an array", dataPath);
                return rowDataList;
            }

            // 3. 获取配置
            int maxPairsPerRow = config.getOptional(HttpConnectorOptions.MAX_PAIRS_PER_ROW).orElse(2);
            String keyPattern = config.getOptional(HttpConnectorOptions.KEY_COLUMN_PATTERN).orElse("key_%d");
            String valuePattern = config.getOptional(HttpConnectorOptions.VALUE_COLUMN_PATTERN).orElse("value_%d");

            // 4：遍历所有对象找到最大键值对数量
            int actualmaxPairs = 0;
            for (int i = 0; i < dataNode.size(); i++) {
                JsonNode itemNode = dataNode.get(i);
                if (itemNode.isObject()) {
                    int currentPairs = Math.min(itemNode.size(), maxPairsPerRow);
                    if (currentPairs > actualmaxPairs) {
                        actualmaxPairs = currentPairs;
                    }
                }
            }

            // 每行列数 = 最大键值对数 × 2（键名+键值）
            int columnsPerRow = actualmaxPairs * 2;

            LOG.debug("Flatten configuration: actualmaxPairs={}, columnsPerRow={}, keyPattern={}, valuePattern={}",
                    actualmaxPairs, columnsPerRow, keyPattern, valuePattern);

            // 5. 遍历所有数组项
            for (int i = 0; i < dataNode.size(); i++) {
                JsonNode itemNode = dataNode.get(i);
                if (!itemNode.isObject()) {
                    LOG.warn("Item {} is not a JSON object", i);
                    continue;
                }

                // 收集所有键值对
                List<Map.Entry<String, JsonNode>> entries = new ArrayList<>();
                Iterator<Map.Entry<String, JsonNode>> fields = itemNode.fields();
                while (fields.hasNext() && entries.size() < maxPairsPerRow) {
                    entries.add(fields.next());
                }

                if (entries.isEmpty()) {
                    LOG.warn("Item {} has no fields", i);
                    continue;
                }

                // 创建行数据
                GenericRowData rowData = new GenericRowData(columnsPerRow);
                int fieldIndex = 0;

                // 填充键值对
                for (int pairIndex = 0; pairIndex < actualmaxPairs; pairIndex++) {
                    if (pairIndex < entries.size()) {
                        Map.Entry<String, JsonNode> entry = entries.get(pairIndex);

                        // 键名
                        rowData.setField(fieldIndex++,
                                StringData.fromString(entry.getKey()));

                        // 键值（智能类型转换）
                        JsonNode valueNode = entry.getValue();
                        Object convertedValue = smartConvertJsonValue(valueNode);
                        rowData.setField(fieldIndex++, convertedValue);

                        LOG.debug("Item {} - Pair {}: {} = {}",
                                i, pairIndex, entry.getKey(),
                                valueNode.isValueNode() ? valueNode.asText() : valueNode.toString());
                    } else {
                        // 不足的字段填null
                        rowData.setField(fieldIndex++, null);
                        rowData.setField(fieldIndex++, null);
                    }
                }

                rowDataList.add(rowData);
            }

            LOG.info("Successfully flattened {} array items into {} rows ({} columns each)",
                    dataNode.size(), rowDataList.size(), columnsPerRow);

        } catch (Exception e) {
            LOG.error("Failed to parse flattened response", e);
            // 不抛出异常，返回空列表，让上层决定是否尝试其他解析方式
        }

        return rowDataList;
    }

    // 检查响应是否成功
    private boolean checkResponseSuccess(JsonNode rootNode) {
        try {
            String successPath = config.getOptional(HttpConnectorOptions.SUCCESS_CODE_PATH).orElse(null);
            Integer expectedCode = config.getOptional(HttpConnectorOptions.SUCCESS_CODE_VALUE).orElse(null);

            if (successPath != null && !successPath.trim().isEmpty() && expectedCode != null) {
                JsonNode codeNode = getJsonNodeByPath(rootNode, successPath);
                if (codeNode != null) {
                    int actualCode = codeNode.asInt();
                    if (actualCode != expectedCode) {
                        LOG.error("API returned error code: {}, expected: {}", actualCode, expectedCode);
                        return false;
                    }
                } else {
                    LOG.debug("Success code path not found: {}", successPath);
                }
            }
            return true;
        } catch (Exception e) {
            LOG.warn("Failed to check response success", e);
            return true; // 检查失败时继续解析
        }
    }

    // 智能类型转换方法
    private Object smartConvertJsonValue(JsonNode valueNode) {
        if (valueNode == null || valueNode.isNull()) {
            return null;
        }

        if (valueNode.isTextual()) {
            return StringData.fromString(valueNode.asText());
        } else if (valueNode.isInt()) {
            return valueNode.asInt();
        } else if (valueNode.isLong()) {
            return valueNode.asLong();
        } else if (valueNode.isDouble()) {
            return valueNode.asDouble();
        } else if (valueNode.isFloat()) {
            return valueNode.floatValue();
        } else if (valueNode.isBoolean()) {
            return valueNode.asBoolean();
        } else if (valueNode.isNumber()) {
            // 其他数字类型转为double
            return valueNode.asDouble();
        } else if (valueNode.isArray() || valueNode.isObject()) {
            // 复杂类型转为JSON字符串
            return StringData.fromString(valueNode.toString());
        }

        // 默认转为字符串
        return StringData.fromString(valueNode.asText());
    }

    private List<RowData> parseResponseRegular(String response) throws Exception {
        List<RowData> rowDataList = new ArrayList<>();

        if (response == null || response.trim().isEmpty()) {
            return rowDataList;
        }

        try {
            LOG.debug("Starting JsonPath parsing");

            // 1. 创建JsonPath上下文
            DocumentContext jsonContext = JsonPath.parse(response);

            // 2. 检查响应状态（如果有配置）
            if (!checkJsonPathResponseSuccess(jsonContext)) {
                return rowDataList;
            }

            // 3. 获取数据路径配置
            String dataPath = config.get(HttpConnectorOptions.DATA_PATH);
            if (dataPath == null || dataPath.trim().isEmpty()) {
                dataPath = "$"; // 默认根节点
            }

            LOG.debug("Using JsonPath data path: {}", dataPath);

            // 4. 尝试读取数据
            Object data;
            try {
                data = jsonContext.read(dataPath);
            } catch (PathNotFoundException e) {
                LOG.error("Data path '{}' not found in response", dataPath);
                return rowDataList;
            }

            LOG.debug("Data extracted from path '{}': type={}",
                    dataPath, data != null ? data.getClass().getSimpleName() : "null");

            // 5. 根据数据类型处理
            if (data == null) {
                LOG.warn("No data found at path: {}", dataPath);
                return rowDataList;
            }

            // 处理数组数据
            if (data instanceof List) {
                List<?> dataList = (List<?>) data;
                LOG.debug("Found array data with {} items", dataList.size());

                // 如果数组元素是Map，尝试转换为RowData
                if (!dataList.isEmpty() && dataList.get(0) instanceof Map) {
                    List<Map<String, Object>> mapList = jsonContext.read(dataPath, List.class);

                    for (Map<String, Object> itemMap : mapList) {
                        RowData rowData = convertMapToRowData(itemMap);
                        if (rowData != null) {
                            rowDataList.add(rowData);
                        }
                    }

                    LOG.info("Parsed {} items from array using JsonPath", rowDataList.size());
                }
                // 如果数组元素是简单值
                else if (rowType.getFieldCount() == 1) {
                    // 表只有一个字段时，每个数组元素作为一行
                    for (Object item : dataList) {
                        GenericRowData rowData = new GenericRowData(1);
                        rowData.setField(0, convertSimpleValue(item, rowType.getTypeAt(0)));
                        rowDataList.add(rowData);
                    }
                    LOG.info("Parsed {} simple values from array", rowDataList.size());
                } else {
                    LOG.warn("Array elements are not maps, but table has multiple fields. Skipping.");
                }
            }
            // 处理单个Map对象
            else if (data instanceof Map) {
                Map<String, Object> dataMap = jsonContext.read(dataPath, Map.class);
                RowData rowData = convertMapToRowData(dataMap);
                if (rowData != null) {
                    rowDataList.add(rowData);
                }
                LOG.info("Parsed single object using JsonPath");
            }
            // 处理简单值
            else {
                LOG.debug("Simple value data: {}", data);
                if (rowType.getFieldCount() == 1) {
                    GenericRowData rowData = new GenericRowData(1);
                    rowData.setField(0, convertSimpleValue(data, rowType.getTypeAt(0)));
                    rowDataList.add(rowData);
                } else {
                    LOG.warn("Simple value found but table has {} fields. Expected 1.", rowType.getFieldCount());
                }
            }

            // 6. 如果JsonPath解析没有数据，尝试使用JsonNode回退
            if (rowDataList.isEmpty()) {
                LOG.debug("JsonPath parsing returned no data, trying JsonNode fallback");
                RowData fallbackRow = parseWithJsonNodeFallback(response);
                if (fallbackRow != null) {
                    rowDataList.add(fallbackRow);
                }
            }

        } catch (Exception e) {
            LOG.error("JsonPath parsing failed", e);
            throw new RuntimeException("Failed to parse response with JsonPath", e);
        }

        return rowDataList;
    }
    // 新增：专门为JsonPath的响应检查
    private boolean checkJsonPathResponseSuccess(DocumentContext jsonContext) {
        try {
            String successPath = config.get(HttpConnectorOptions.SUCCESS_CODE_PATH);
            Integer expectedCode = config.get(HttpConnectorOptions.SUCCESS_CODE_VALUE);

            if (successPath != null && !successPath.trim().isEmpty() && expectedCode != null) {
                try {
                    Integer actualCode = jsonContext.read(successPath, Integer.class);
                    if (actualCode != null && actualCode != expectedCode) {
                        // 提取错误信息
                        String errorMsgPath = config.get(HttpConnectorOptions.ERROR_MSG_PATH);
                        String errorMsg = "Unknown error";
                        if (errorMsgPath != null && !errorMsgPath.trim().isEmpty()) {
                            try {
                                errorMsg = jsonContext.read(errorMsgPath, String.class);
                            } catch (Exception e) {
                                LOG.warn("Failed to extract error message from path: {}", errorMsgPath);
                            }
                        }
                        LOG.error("API returned error: code={}, message={}", actualCode, errorMsg);
                        return false;
                    }
                } catch (PathNotFoundException e) {
                    LOG.debug("Success code path not found: {}, skipping validation", successPath);
                }
            }
            return true;
        } catch (Exception e) {
            LOG.warn("Failed to check response success with JsonPath", e);
            return true; // 检查失败时继续解析
        }
    }

    // 辅助方法：使用JsonNode作为回退
    private RowData parseWithJsonNodeFallback(String response) throws Exception {
        try {
            JsonNode rootNode = mapper.readTree(response);

            // 检查是否有data路径
            String dataPath = config.get(HttpConnectorOptions.DATA_PATH);
            if (dataPath != null && !dataPath.trim().isEmpty() && !dataPath.equals("$")) {
                // 尝试手动解析路径
                String cleanPath = dataPath.replace("$.", "").replace("$", "");
                String[] pathParts = cleanPath.split("\\.");

                JsonNode currentNode = rootNode;
                for (String part : pathParts) {
                    if (currentNode.has(part)) {
                        currentNode = currentNode.get(part);
                    } else {
                        return null;
                    }
                }
                rootNode = currentNode;
            }

            // 转换为RowData
            GenericRowData rowData = new GenericRowData(rowType.getFieldCount());

            for (int i = 0; i < rowType.getFieldCount(); i++) {
                String fieldName = rowType.getFieldNames().get(i);
                LogicalType fieldType = rowType.getTypeAt(i);
                JsonNode fieldValue = rootNode.get(fieldName);
                Object convertedValue = convertJsonValue(fieldValue, fieldType);
                rowData.setField(i, convertedValue);
            }

            return rowData;
        } catch (Exception e) {
            LOG.debug("JsonNode fallback also failed", e);
            return null;
        }
    }

    // 转换简单值（用于数组元素）
    private Object convertSimpleValue(Object value, LogicalType fieldType) {
        if (value == null) {
            return null;
        }

        String strValue = value.toString();

        switch (fieldType.getTypeRoot()) {
            case VARCHAR:
            case CHAR:
                return StringData.fromString(strValue);
            case INTEGER:
                try {
                    if (value instanceof Number) {
                        return ((Number) value).intValue();
                    }
                    return Integer.parseInt(strValue);
                } catch (NumberFormatException e) {
                    return null;
                }
            case BIGINT:
                try {
                    if (value instanceof Number) {
                        return ((Number) value).longValue();
                    }
                    return Long.parseLong(strValue);
                } catch (NumberFormatException e) {
                    return null;
                }
            case DOUBLE:
                try {
                    if (value instanceof Number) {
                        return ((Number) value).doubleValue();
                    }
                    return Double.parseDouble(strValue);
                } catch (NumberFormatException e) {
                    return null;
                }
            case FLOAT:
                try {
                    if (value instanceof Number) {
                        return ((Number) value).floatValue();
                    }
                    return Float.parseFloat(strValue);
                } catch (NumberFormatException e) {
                    return null;
                }
            case BOOLEAN:
                if (value instanceof Boolean) {
                    return value;
                }
                return "true".equalsIgnoreCase(strValue) || "1".equals(strValue);
            default:
                return StringData.fromString(strValue);
        }
    }
    // 回退方法：原始解析逻辑（保持向后兼容）
    private RowData parseResponseLegacy(String response) throws Exception {
        // 这里放你之前旧的 parseResponse 逻辑
        // 用于处理非标准 JSON 或简单响应
        if (response != null && !response.trim().isEmpty()) {
            try {
                JsonNode jsonNode = mapper.readTree(response);
                GenericRowData rowData = new GenericRowData(this.rowType.getFieldCount());

                for (int i = 0; i < this.rowType.getFieldCount(); ++i) {
                    String fieldName = (String) this.rowType.getFieldNames().get(i);
                    LogicalType fieldType = this.rowType.getTypeAt(i);
                    JsonNode fieldValue = jsonNode.get(fieldName);
                    Object convertedValue = this.convertJsonValue(fieldValue, fieldType);
                    rowData.setField(i, convertedValue);
                }

                return rowData;
            } catch (Exception e) {
                LOG.error("Legacy parser also failed", e);
            }
        }
        return null;
    }

    private JsonNode getJsonNodeByPath(JsonNode rootNode, String path) {
        if (path == null || path.trim().isEmpty() || "$".equals(path.trim())) {
            return rootNode;
        }

        try {
            // 使用JsonPath来获取，而不是手动解析
            DocumentContext context = JsonPath.parse(rootNode.toString());
            Object result = context.read(path);

            if (result instanceof Map) {
                return mapper.valueToTree(result);
            } else if (result instanceof List) {
                return mapper.valueToTree(result);
            } else {
                // 简单值
                return mapper.valueToTree(Collections.singletonMap("value", result));
            }
        } catch (Exception e) {
            LOG.warn("Failed to get JsonNode by path: {}", path, e);
            return null;
        }
    }

    // 新增方法：将 Map 转换为 RowData
    private RowData convertMapToRowData(Map<String, Object> dataMap) {
        if (dataMap == null || dataMap.isEmpty()) {
            return null;
        }

        GenericRowData rowData = new GenericRowData(rowType.getFieldCount());

        for (int i = 0; i < rowType.getFieldCount(); i++) {
            String fieldName = rowType.getFieldNames().get(i);
            LogicalType fieldType = rowType.getTypeAt(i);

            Object value = dataMap.get(fieldName);
            Object convertedValue = convertValue(value, fieldType);
            rowData.setField(i, convertedValue);

            LOG.debug("Mapped field [{}]: {} -> {}", fieldName, value, convertedValue);
        }

        return rowData;
    }

    // 新增方法：通用值转换
    private Object convertValue(Object value, LogicalType fieldType) {
        if (value == null) {
            return null;
        }

        // 这里可以复用之前的 convertJsonValue 逻辑
        // 但需要适配 Object 类型而不是 JsonNode
        // 简单实现：
        String strValue = value.toString();

        switch (fieldType.getTypeRoot()) {
            case VARCHAR:
            case CHAR:
                return StringData.fromString(strValue);
            case INTEGER:
                try {
                    return Integer.parseInt(strValue);
                } catch (NumberFormatException e) {
                    LOG.warn("Failed to parse integer: {}", strValue);
                    return null;
                }
            case BIGINT:
                try {
                    return Long.parseLong(strValue);
                } catch (NumberFormatException e) {
                    LOG.warn("Failed to parse long: {}", strValue);
                    return null;
                }
            case DOUBLE:
                try {
                    return Double.parseDouble(strValue);
                } catch (NumberFormatException e) {
                    LOG.warn("Failed to parse double: {}", strValue);
                    return null;
                }
            case FLOAT:
                try {
                    return Float.parseFloat(strValue);
                } catch (NumberFormatException e) {
                    LOG.warn("Failed to parse float: {}", strValue);
                    return null;
                }
            case BOOLEAN:
                if ("true".equalsIgnoreCase(strValue) || "1".equals(strValue)) {
                    return true;
                } else if ("false".equalsIgnoreCase(strValue) || "0".equals(strValue)) {
                    return false;
                }
                return null;
            default:
                return StringData.fromString(strValue);
        }
    }

    private Object convertJsonValue(JsonNode fieldValue, LogicalType fieldType) {
        if (fieldValue != null && !fieldValue.isNull()) {
            switch (fieldType.getTypeRoot()) {
                case VARCHAR:
                case CHAR:
                    return StringData.fromString(fieldValue.asText());
                case INTEGER:
                    return fieldValue.asInt();
                case BIGINT:
                    return fieldValue.asLong();
                case DOUBLE:
                    return fieldValue.asDouble();
                case FLOAT:
                    return (float) fieldValue.asDouble();
                case BOOLEAN:
                    return fieldValue.asBoolean();
                case DECIMAL:
                    // DECIMAL类型需要特殊处理
                    try {
                        // 转换为BigDecimal，然后转为StringData或DecimalData
                        return StringData.fromString(fieldValue.decimalValue().toPlainString());
                    } catch (Exception e) {
                        LOG.warn("Failed to parse DECIMAL field, falling back to string", e);
                        return StringData.fromString(fieldValue.asText());
                    }
                case DATE:
                    // DATE类型通常用整数表示天数
                    return fieldValue.asInt();
                case TIME_WITHOUT_TIME_ZONE:
                    // TIME类型用整数表示毫秒
                    return fieldValue.asInt();
                case TIMESTAMP_WITHOUT_TIME_ZONE:
                case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                    // TIMESTAMP类型
                    try {
                        return fieldValue.asLong();
                    } catch (Exception e) {
                        // 如果不是数字，尝试解析字符串时间戳
                        LOG.warn("Failed to parse TIMESTAMP as long, trying text", e);
                        return StringData.fromString(fieldValue.asText());
                    }
                case ARRAY:
                case MAP:
                case ROW:
                    // 复杂类型序列化为字符串
                    return StringData.fromString(fieldValue.toString());
                default:
                    LOG.warn("Unhandled logical type root: {} for field value: {}, falling back to string",
                            fieldType.getTypeRoot(), fieldValue);
                    return StringData.fromString(fieldValue.toString());
            }
        } else {
            return null;
        }
    }
    // 流式JsonPath解析（大JSON优化版）
    private List<RowData> parseResponseStreamingJsonPath(String response) throws Exception {
        List<RowData> rowDataList = new ArrayList<>();

        LOG.info("开始流式JsonPath解析");
        long startTime = System.currentTimeMillis();

        try {
            // 1. 先使用JsonPath定位到数据数组
            DocumentContext jsonContext = JsonPath.parse(response);

            // 检查响应状态
            if (!checkJsonPathResponseSuccess(jsonContext)) {
                return rowDataList;
            }

            // 获取数据路径
            String dataPath = config.get(HttpConnectorOptions.DATA_PATH);
            if (dataPath == null || dataPath.trim().isEmpty()) {
                dataPath = "$";
            }

            // 2. 提取数据（可能是数组或对象）
            Object data = jsonContext.read(dataPath);

            if (data == null) {
                LOG.warn("JsonPath路径 {} 未找到数据", dataPath);
                return rowDataList;
            }

            // 3. 如果是数组，使用流式解析
            if (data instanceof List) {
                List<?> dataList = (List<?>) data;
                LOG.info("找到数组数据，共 {} 条记录，开始流式解析", dataList.size());

                // 将List转换为JSON数组字符串，进行流式解析
                String arrayJson = mapper.writeValueAsString(dataList);
                rowDataList = parseJsonArrayStreaming(arrayJson);

            } else if (data instanceof Map) {
                // 单个对象，直接转换
                Map<String, Object> dataMap = (Map<String, Object>) data;
                RowData rowData = convertMapToRowData(dataMap);
                if (rowData != null) {
                    rowDataList.add(rowData);
                }
            } else {
                // 简单值
                if (rowType.getFieldCount() == 1) {
                    GenericRowData rowData = new GenericRowData(1);
                    rowData.setField(0, convertSimpleValue(data, rowType.getTypeAt(0)));
                    rowDataList.add(rowData);
                }
            }

            LOG.info("流式JsonPath解析完成: {} 条记录，耗时 {} ms",
                    rowDataList.size(), System.currentTimeMillis() - startTime);

        } catch (Exception e) {
            LOG.error("流式JsonPath解析失败，回退到常规解析", e);
            // 回退到原有JsonPath解析
            rowDataList = parseResponseRegular(response);
        }

        return rowDataList;
    }

    // 流式解析JSON数组
    private List<RowData> parseJsonArrayStreaming(String arrayJson) throws IOException {
        List<RowData> rowDataList = new ArrayList<>();

        JsonFactory factory = new JsonFactory();
        try (JsonParser parser = factory.createParser(arrayJson)) {

            // 验证是数组开始
            if (parser.nextToken() != JsonToken.START_ARRAY) {
                LOG.warn("不是有效的JSON数组");
                return rowDataList;
            }

            int recordCount = 0;

            // 遍历数组中的每个元素
            while (parser.nextToken() != JsonToken.END_ARRAY) {
                if (parser.currentToken() == JsonToken.START_OBJECT) {
                    // 解析单个对象
                    JsonNode node = mapper.readTree(parser);

                    // 根据当前解析模式转换
                    RowData rowData = null;
                    String parseMode = config.getOptional(HttpConnectorOptions.PARSE_MODE).orElse("default");

                    if ("flatten".equalsIgnoreCase(parseMode)) {
                        rowData = convertJsonNodeToRowDataFlatten(node);
                    } else {
                        // jsonpath或default模式
                        rowData = convertJsonNodeToRowData(node);
                    }

                    if (rowData != null) {
                        rowDataList.add(rowData);
                        recordCount++;

                        // 进度日志
                        if (recordCount % 1000 == 0) {
                            LOG.debug("流式解析进度: {} 条记录", recordCount);
                        }
                    }
                }
            }

            LOG.info("流式数组解析完成: {} 条记录", recordCount);
        }

        return rowDataList;
    }
    // 流式展平解析
    private List<RowData> parseResponseStreamingFlatten(String response) throws Exception {
        List<RowData> rowDataList = new ArrayList<>();

        LOG.info("开始流式展平解析");

        try {
            // 1. 先定位到数据数组
            DocumentContext jsonContext = JsonPath.parse(response);

            // 检查响应状态
            if (!checkJsonPathResponseSuccess(jsonContext)) {
                return rowDataList;
            }

            // 获取数据路径
            String dataPath = config.get(HttpConnectorOptions.DATA_PATH);
            Object data = jsonContext.read(dataPath);

            if (data instanceof List) {
                List<?> dataList = (List<?>) data;
                LOG.info("展平解析：找到 {} 个数组元素", dataList.size());

                // 获取展平配置
                int maxPairsPerRow = config.getOptional(HttpConnectorOptions.MAX_PAIRS_PER_ROW).orElse(2);
                String keyPattern = config.getOptional(HttpConnectorOptions.KEY_COLUMN_PATTERN).orElse("key_%d");
                String valuePattern = config.getOptional(HttpConnectorOptions.VALUE_COLUMN_PATTERN).orElse("value_%d");

                // 直接使用设置的最大键值对数来确定字段数
                int maxPairs = maxPairsPerRow;
                int columnsPerRow = maxPairs * 2;

                // 流式处理每个元素
                for (Object item : dataList) {
                    if (item instanceof Map) {
                        Map<?, ?> itemMap = (Map<?, ?>) item;
                        RowData rowData = convertMapToFlattenRowData(itemMap, columnsPerRow,
                                maxPairs, keyPattern, valuePattern);
                        if (rowData != null) {
                            rowDataList.add(rowData);
                        }
                    }
                }

            } else {
                // 不是数组，回退到原有展平解析
                LOG.warn("数据不是数组，回退到常规展平解析");
                rowDataList = parseFlattenedResponse(response);
            }

        } catch (Exception e) {
            LOG.error("流式展平解析失败，回退到常规展平解析", e);
            rowDataList = parseFlattenedResponse(response);
        }

        return rowDataList;
    }

    // 转换Map为展平的行数据
    private RowData convertMapToFlattenRowData(Map<?, ?> itemMap, int columnsPerRow,
                                               int maxPairs, String keyPattern, String valuePattern) {
        GenericRowData rowData = new GenericRowData(columnsPerRow);


        // 收集所有键值对
        List<? extends Map.Entry<?, ?>> entries = new ArrayList<>(itemMap.entrySet());
        // 判断设置的最大键值对，满不满足当前map的键值对要求
        int actualPairs = entries.size();

        // 检查实际键值对数是否超过配置
        if (actualPairs > maxPairs) {
            // 获取具体的键名，便于排查
            List<String> keys = new ArrayList<>();
            for (Map.Entry<?, ?> entry : entries) {
                keys.add(entry.getKey() != null ? entry.getKey().toString() : "null");
            }

            // 获取前几个值作为示例
            StringBuilder valueExamples = new StringBuilder();
            int sampleCount = Math.min(3, entries.size());
            for (int i = 0; i < sampleCount; i++) {
                Map.Entry<?, ?> entry = entries.get(i);
                valueExamples.append(entry.getKey())
                        .append("=")
                        .append(entry.getValue() != null ? entry.getValue().toString() : "null");
                if (i < sampleCount - 1) {
                    valueExamples.append(", ");
                }
            }

            // 抛出异常停止作业
            throw new RuntimeException(String.format(
                    "数据丢失风险：当前记录有 %d 个键值对，超过配置的最大值 %d。\n" +
                            "键名列表：%s\n" +
                            "值示例：%s\n" +
                            "请将 'flatten.max-pairs-per-row' 配置增加到 %d 或以上以避免数据丢失。",
                    actualPairs, maxPairs,
                    String.join(", ", keys),
                    valueExamples.toString(),
                    actualPairs
            ));
        }

        int fieldIndex = 0;
        for (int i = 0; i < maxPairs; i++) {
            if (i < actualPairs) {
                Map.Entry<?, ?> entry = entries.get(i);

                // 键名
                String key = entry.getKey() != null ? entry.getKey().toString() : "";
                rowData.setField(fieldIndex++, StringData.fromString(key));

                // 键值
                Object value = entry.getValue();
                Object convertedValue = convertSimpleValue(value,
                        rowType.getFieldCount() > fieldIndex ?
                                rowType.getTypeAt(fieldIndex) : null);
                rowData.setField(fieldIndex++, convertedValue);
            } else {
                // 不足的字段填null
                rowData.setField(fieldIndex++, null);
                rowData.setField(fieldIndex++, null);
            }
        }

        return rowData;
    }
    // JsonNode转换为RowData（支持原有逻辑）
    private RowData convertJsonNodeToRowData(JsonNode node) {
        if (node == null || !node.isObject()) {
            return null;
        }

        // 复用原有的convertMapToRowData逻辑
        try {
            Map<String, Object> dataMap = mapper.convertValue(node, Map.class);
            return convertMapToRowData(dataMap);
        } catch (Exception e) {
            LOG.warn("JsonNode转Map失败，尝试直接转换", e);

            // 直接转换
            GenericRowData rowData = new GenericRowData(rowType.getFieldCount());
            for (int i = 0; i < rowType.getFieldCount(); i++) {
                String fieldName = rowType.getFieldNames().get(i);
                LogicalType fieldType = rowType.getTypeAt(i);

                JsonNode fieldValue = node.get(fieldName);
                Object convertedValue = convertJsonValue(fieldValue, fieldType);
                rowData.setField(i, convertedValue);
            }
            return rowData;
        }
    }

    // JsonNode转换为展平行数据
    private RowData convertJsonNodeToRowDataFlatten(JsonNode node) {
        if (node == null || !node.isObject()) {
            return null;
        }

        // 获取展平配置
        int maxPairsPerRow = config.getOptional(HttpConnectorOptions.MAX_PAIRS_PER_ROW).orElse(2);
        String keyPattern = config.getOptional(HttpConnectorOptions.KEY_COLUMN_PATTERN).orElse("key_%d");
        String valuePattern = config.getOptional(HttpConnectorOptions.VALUE_COLUMN_PATTERN).orElse("value_%d");

        // 收集字段
        Iterator<Map.Entry<String, JsonNode>> fields = node.fields();
        List<Map.Entry<String, JsonNode>> entries = new ArrayList<>();
        while (fields.hasNext() && entries.size() < maxPairsPerRow) {
            entries.add(fields.next());
        }

        int columnsPerRow = maxPairsPerRow * 2;
        GenericRowData rowData = new GenericRowData(columnsPerRow);

        int fieldIndex = 0;
        for (int i = 0; i < maxPairsPerRow; i++) {
            if (i < entries.size()) {
                Map.Entry<String, JsonNode> entry = entries.get(i);

                // 键名
                rowData.setField(fieldIndex++, StringData.fromString(entry.getKey()));

                // 键值（智能转换）
                JsonNode valueNode = entry.getValue();
                Object convertedValue = smartConvertJsonValue(valueNode);
                rowData.setField(fieldIndex++, convertedValue);
            } else {
                // 不足的字段填null
                rowData.setField(fieldIndex++, null);
                rowData.setField(fieldIndex++, null);
            }
        }

        return rowData;
    }

    // ================ 流式解析相关方法（streaming.parse=true 时使用） ================

    /**
     * 将 data.path 解析为字段名段列表，自动去除 JsonPath 通配符和索引标记。
     * 例如 "$.data.items" → ["data", "items"]
     *       "$.data[*]" → ["data"]
     *       "$" → []
     *       "$.data[0].items" → ["data", "items"]
     */
    private static List<String> parseDataPathSegments(String dataPath) {
        if (dataPath == null || dataPath.trim().isEmpty()) {
            return Collections.emptyList();
        }
        String path = dataPath.trim();
        if (path.startsWith("$")) {
            path = path.substring(1);
        }
        if (path.startsWith(".")) {
            path = path.substring(1);
        }
        if (path.isEmpty()) {
            return Collections.emptyList();
        }
        String[] rawSegments = path.split("\\.");
        List<String> cleaned = new ArrayList<>();
        for (String seg : rawSegments) {
            // 去除 [*] [0] [1] 等 JsonPath 索引/通配符标记
            String clean = seg.replaceAll("\\[.*?\\]", "");
            if (!clean.isEmpty()) {
                cleaned.add(clean);
            }
        }
        return cleaned;
    }

    /**
     * 从 JSONPath 中提取末端的简单字段名（去除 "$.a.b.c" 中的 "$.a.b." 部分）。
     * 例如 "$.code" → "code"，"$.result.code" → "code"。
     */
    private static String extractLeafFieldName(String jsonPath) {
        if (jsonPath == null || jsonPath.trim().isEmpty()) return null;
        String path = jsonPath.trim();
        int dotIdx = path.lastIndexOf('.');
        if (dotIdx >= 0) return path.substring(dotIdx + 1);
        int bracketIdx = path.lastIndexOf('[');
        if (bracketIdx >= 0) return path.substring(bracketIdx + 1).replace("]", "").replace("'", "").replace("\"", "");
        return path;
    }

    /**
     * 在 Jackson JsonParser 中导航到 data.path 指定的 JSON 数组位置。
     * 同时在此过程中记录校验字段（code、msg 等）的值。
     *
     * 返回的 JsonParser 已定位在 START_ARRAY token 上，调用方应立刻开始逐元素消费。
     */
    private JsonParser navigateToDataArray(InputStream inputStream, String dataPath) throws Exception {
        JsonFactory factory = new JsonFactory();
        JsonParser parser = factory.createParser(inputStream);

        // 解析数据路径
        List<String> segments = parseDataPathSegments(dataPath);
        LOG.info("流式路径段: {} (原始 data.path: {})", segments, dataPath);

        // 配置校验
        String successCodePath = config.get(HttpConnectorOptions.SUCCESS_CODE_PATH);
        Integer expectedCode = config.get(HttpConnectorOptions.SUCCESS_CODE_VALUE);
        String errorMsgPath = config.get(HttpConnectorOptions.ERROR_MSG_PATH);

        // 预提取字段名
        String successField = extractLeafFieldName(successCodePath);
        String errorField = extractLeafFieldName(errorMsgPath);

        // 校验值暂存
        Integer actualCode = null;
        String errorMsg = null;

        // 段深度追踪
        int segmentIdx = 0;        // 下一个要匹配的段索引
        boolean inDataPath = false; // 是否已进入数据路径内部

        // 读取首 token
        parser.nextToken();
        if (parser.currentToken() != JsonToken.START_OBJECT && parser.currentToken() != JsonToken.START_ARRAY) {
            throw new RuntimeException("响应不是有效的 JSON: 期望 OBJECT 或 ARRAY，实际为 " + parser.currentToken());
        }

        // data.path = "$" 且根节点就是数组
        if (segments.isEmpty()) {
            if (parser.currentToken() == JsonToken.START_ARRAY) {
                validateStreamCode(actualCode, expectedCode, errorMsg);
                return parser;
            }
            LOG.warn("data.path='$' 但根节点不是数组，将在根对象中自动查找数组");
        }

        // ================ 导航主循环 ================
        while (parser.nextToken() != null) {
            switch (parser.currentToken()) {

                case FIELD_NAME:
                    String fieldName = parser.getCurrentName();
                    LOG.info("导航 token: FIELD_NAME '{}' (inDataPath={}, segmentIdx={})",
                            fieldName, inDataPath, segmentIdx);

                    if (inDataPath) {
                        // ----- 已在数据路径内部，只关心匹配下一段的字段 -----
                        parser.nextToken(); // 移动到值

                        if (segmentIdx < segments.size() && fieldName.equals(segments.get(segmentIdx))) {
                            // 匹配下一段，继续深入
                            segmentIdx++;
                            if (segmentIdx >= segments.size()) {
                                verifyIsArray(parser, dataPath);
                                validateStreamCode(actualCode, expectedCode, errorMsg);
                                return parser;
                            }
                            verifyIsObject(parser, segments, segmentIdx - 1);
                            // data path 内部的对象，继续找下一段
                        } else {
                            // data path 内部的非目标字段，跳过
                            skipCurrentValue(parser);
                        }
                    } else {
                        // ----- 不在数据路径内部（顶层对象），匹配入口段或校验字段 -----
                        JsonToken valueToken = parser.nextToken(); // 移动到值
                        LOG.info("  值 token: {} (fieldName='{}')", valueToken, fieldName);

                        if (segmentIdx < segments.size() && fieldName.equals(segments.get(segmentIdx))) {
                            // 找到数据路径入口
                            LOG.debug("进入 data.path[{}]: '{}'", segmentIdx, fieldName);
                            inDataPath = true;
                            segmentIdx++;
                            if (segmentIdx >= segments.size()) {
                                verifyIsArray(parser, dataPath);
                                validateStreamCode(actualCode, expectedCode, errorMsg);
                                return parser;
                            }
                            verifyIsObject(parser, segments, segmentIdx - 1);
                        } else if (successField != null && fieldName.equals(successField)) {
                            actualCode = parser.getValueAsInt();
                            LOG.debug("记录校验字段 {} = {}", fieldName, actualCode);
                        } else if (errorField != null && fieldName.equals(errorField)) {
                            errorMsg = parser.getText();
                            LOG.debug("记录错误信息字段 {} = {}", fieldName, errorMsg);
                        } else {
                            skipCurrentValue(parser);
                        }
                    }
                    break;

                case END_OBJECT:
                    if (inDataPath) {
                        // 在数据路径内部遇到对象结束 — 说明段路径走不通
                        throw new RuntimeException("在 data.path '" + dataPath + "' 导航中断：路径段 '" +
                                segments.get(Math.min(segmentIdx, segments.size() - 1)) + "' 未找到");
                    }
                    break;

                default:
                    LOG.info("导航忽略 token: {} (inDataPath={}, segmentIdx={})",
                            parser.currentToken(), inDataPath, segmentIdx);
                    break;
            }
        }

        throw new RuntimeException("未能在响应中找到 data.path 指定的位置: " + dataPath);
    }

    private void verifyIsArray(JsonParser parser, String dataPath) {
        if (parser.currentToken() != JsonToken.START_ARRAY) {
            throw new RuntimeException("data.path '" + dataPath + "' 未指向数组，实际为 " + parser.currentToken() +
                    "，请检查 data.path 配置是否指向一个 JSON 数组");
        }
    }

    private void verifyIsObject(JsonParser parser, List<String> segments, int segmentIndex) {
        if (parser.currentToken() != JsonToken.START_OBJECT) {
            throw new RuntimeException("路径段 '" + segments.get(segmentIndex) + "' 的值不是对象类型，无法继续导航。" +
                    "data.path 各段（除了最后一段）必须对应 JSON 对象");
        }
    }

    /**
     * 跳过当前值（如果是对象或数组，跳过整个子树）。
     */
    private void skipCurrentValue(JsonParser parser) throws IOException {
        if (parser.currentToken() == JsonToken.START_OBJECT || parser.currentToken() == JsonToken.START_ARRAY) {
            parser.skipChildren();
        }
    }

    /**
     * 校验响应码，失败时抛异常终止任务。
     */
    private void validateStreamCode(Integer actualCode, Integer expectedCode, String errorMsg) {
        if (expectedCode != null && actualCode != null && !actualCode.equals(expectedCode)) {
            String msg = errorMsg != null ? errorMsg : "未知错误";
            throw new RuntimeException(String.format(
                    "API 返回错误码: actual=%d, expected=%d, errorMsg=%s",
                    actualCode, expectedCode, msg));
        }
    }

    /**
     * 从已定位到 START_ARRAY 的 parser 中逐元素读取，转换并 collect。
     */
    private void consumeStreaming(JsonParser parser, SourceFunction.SourceContext<RowData> ctx) throws Exception {
        String parseMode = config.getOptional(HttpConnectorOptions.PARSE_MODE).orElse("default");
        int recordCount = 0;
        long startTime = System.currentTimeMillis();

        LOG.info("开始流式消费 JSON 数组元素，解析模式: {}", parseMode);

        while (parser.nextToken() != JsonToken.END_ARRAY) {
            if (parser.currentToken() == JsonToken.START_OBJECT) {
                JsonNode node = mapper.readTree(parser);

                RowData rowData;
                if ("flatten".equalsIgnoreCase(parseMode)) {
                    rowData = convertJsonNodeToRowDataFlatten(node);
                } else {
                    // jsonpath / legacy / default 都走字段名映射
                    rowData = convertJsonNodeToRowData(node);
                }

                if (rowData != null) {
                    synchronized (ctx.getCheckpointLock()) {
                        ctx.collect(rowData);
                    }
                    recordCount++;

                    if (recordCount % 1000 == 0) {
                        LOG.info("流式解析进度: {} 条记录, 耗时 {} ms",
                                recordCount, System.currentTimeMillis() - startTime);
                    }
                }
            }
        }

        LOG.info("流式解析完成: {} 条记录, 总耗时 {} ms",
                recordCount, System.currentTimeMillis() - startTime);
    }

    public void cancel() {
        LOG.info("Cancelling HTTP source");
        this.isRunning = false;
    }
}