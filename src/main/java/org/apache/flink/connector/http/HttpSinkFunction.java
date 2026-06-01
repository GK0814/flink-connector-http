package org.apache.flink.connector.http;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.http.HttpResponse;
import org.apache.http.client.HttpClient;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.client.methods.HttpRequestBase;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.HttpClientBuilder;
import org.apache.http.util.EntityUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class HttpSinkFunction extends RichSinkFunction<RowData> {
    private static final Logger LOG = LoggerFactory.getLogger(HttpSinkFunction.class);
    private static final ObjectMapper mapper = new ObjectMapper();
    private final ReadableConfig config;
    private final DataType physicalRowDataType;
    private transient HttpClient client;
    private transient List<RowData> batch;
    private transient long lastFlushTime;
    private final int batchSize;
    private final long batchInterval;
    private final boolean useRowDataAsBody;
    private final String staticBody;
    private final String bodyTemplate;
    private final Map<String, String> params;

    public HttpSinkFunction(ReadableConfig config, DataType physicalRowDataType) {
        this.config = config;
        this.physicalRowDataType = physicalRowDataType;
        this.batchSize = (Integer)config.get(HttpConnectorOptions.BATCH_SIZE);
        this.batchInterval = (Long)config.get(HttpConnectorOptions.BATCH_INTERVAL);
        this.useRowDataAsBody = (Boolean)config.get(HttpConnectorOptions.BODY_USE_ROW_DATA);
        this.staticBody = (String)config.get(HttpConnectorOptions.BODY);
        this.bodyTemplate = (String)config.get(HttpConnectorOptions.BODY_TEMPLATE);
        this.params = HttpParamUtils.parseParams((String)config.get(HttpConnectorOptions.PARAMS));
    }

    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        int connectTimeout = (Integer)this.config.get(HttpConnectorOptions.CONNECT_TIMEOUT);
        int socketTimeout = (Integer)this.config.get(HttpConnectorOptions.SOCKET_TIMEOUT);
        this.client = HttpClientBuilder.create().setConnectionTimeToLive((long)connectTimeout, TimeUnit.MILLISECONDS).build();
        this.batch = new ArrayList(this.batchSize);
        this.lastFlushTime = System.currentTimeMillis();
        LOG.info("Initialized HTTP sink with batch size: {}, batch interval: {}ms, useRowDataAsBody: {}", new Object[]{this.batchSize, this.batchInterval, this.useRowDataAsBody});
    }

    public void invoke(RowData rowData, SinkFunction.Context context) throws Exception {
        LOG.info("Received row data for sink, current batch size: {}/{}", this.batch.size(), this.batchSize);
        this.batch.add(rowData);
        LOG.info("Added to batch, new size: {}/{}", this.batch.size(), this.batchSize);
        boolean shouldFlush = this.batch.size() >= this.batchSize || System.currentTimeMillis() - this.lastFlushTime >= this.batchInterval;
        if (shouldFlush) {
            LOG.info("Flushing batch due to {}: size={}, time elapsed={}ms", new Object[]{this.batch.size() >= this.batchSize ? "size" : "time", this.batch.size(), System.currentTimeMillis() - this.lastFlushTime});
            this.flushBatch();
        } else {
            LOG.info("Batch not yet ready: {}/{}, time remaining: {}ms", new Object[]{this.batch.size(), this.batchSize, this.batchInterval - (System.currentTimeMillis() - this.lastFlushTime)});
        }

    }

    public void close() throws Exception {
        if (this.batch != null && !this.batch.isEmpty()) {
            LOG.info("Flushing remaining {} records on close", this.batch.size());
            this.flushBatch();
        }

        super.close();
    }

    private void flushBatch() throws Exception {
        if (this.batch.isEmpty()) {
            LOG.info("Batch is empty, skipping flush");
        } else {
            String url = (String)this.config.get(HttpConnectorOptions.URL);
            String method = (String)this.config.get(HttpConnectorOptions.METHOD);
            int maxRetries = (Integer)this.config.get(HttpConnectorOptions.RETRY_MAX_ATTEMPTS);
            long retryDelay = (Long)this.config.get(HttpConnectorOptions.RETRY_DELAY);
            Map<String, String> headers = HttpHeaderUtils.buildHeaders(this.config);
            String finalUrl = this.buildFinalUrl(url, method);
            String jsonPayload = this.buildPayloadForBatch();
            LOG.info("=== FLUSHING BATCH ===");
            LOG.info("Batch size: {}", this.batch.size());
            LOG.info("Target URL: {}", finalUrl);
            LOG.info("Method: {}", method);
            LOG.info("Headers: {}", headers);
            LOG.info("Payload length: {}", jsonPayload.length());
            LOG.info("Payload preview: {}", jsonPayload.substring(0, Math.min(200, jsonPayload.length())));
            int attempt = 0;

            while(attempt < maxRetries) {
                try {
                    HttpRequestBase request = this.createHttpRequest(finalUrl, method, jsonPayload, headers);
                    LOG.info("Executing batch HTTP request...");
                    HttpResponse response = this.client.execute(request);
                    String responseBody = EntityUtils.toString(response.getEntity());
                    int statusCode = response.getStatusLine().getStatusCode();
                    if (statusCode >= 200 && statusCode < 300) {
                        LOG.info("Successfully sent batch of {} records to HTTP endpoint", this.batch.size());
                        LOG.info("Response status: {}", statusCode);
                        LOG.info("Response body: {}", responseBody);
                        break;
                    }

                    throw new RuntimeException("HTTP error: " + statusCode + " - " + response.getStatusLine().getReasonPhrase() + ", response: " + responseBody);
                } catch (Exception e) {
                    ++attempt;
                    if (attempt >= maxRetries) {
                        LOG.error("Failed to send batch data after {} attempts", maxRetries, e);
                        throw e;
                    }

                    LOG.warn("Batch HTTP request failed, retrying in {} ms (attempt {}/{})", new Object[]{retryDelay, attempt, maxRetries});
                    Thread.sleep(retryDelay);
                }
            }

            this.batch.clear();
            this.lastFlushTime = System.currentTimeMillis();
            LOG.info("Batch cleared, ready for new records");
        }
    }

    private String buildFinalUrl(String url, String method) {
        return this.params != null && !this.params.isEmpty() ? HttpParamUtils.buildUrlWithParams(url, this.params) : url;
    }

    private String buildPayloadForBatch() throws Exception {
        LOG.info("Building payload for batch of {} records", this.batch.size());
        if (!this.useRowDataAsBody) {
            LOG.info("Using static body for batch");
            return this.staticBody != null && !this.staticBody.trim().isEmpty() ? this.staticBody : "{}";
        } else {
            if (this.bodyTemplate != null && !this.bodyTemplate.trim().isEmpty()) {
                LOG.info("Using body template for batch: {}", this.bodyTemplate);
                LOG.warn("Body template is not well supported for batch operations, using default array format");
            }

            LOG.info("Using dynamic row data as JSON array for batch");
            if (this.batch.size() == 1) {
                return this.convertRowDataToJson((RowData)this.batch.get(0));
            } else {
                ArrayNode batchArray = mapper.createArrayNode();

                for(int i = 0; i < this.batch.size(); ++i) {
                    RowData rowData = (RowData)this.batch.get(i);
                    ObjectNode jsonNode = this.convertRowDataToObjectNode(rowData);
                    batchArray.add(jsonNode);
                    LOG.info("Added record {} to batch array: {}", i, jsonNode);
                }

                String jsonArray = mapper.writeValueAsString(batchArray);
                LOG.info("Final batch JSON array with {} records", this.batch.size());
                return jsonArray;
            }
        }
    }

    private Map<String, Object> convertRowDataToMap(RowData rowData) {
        RowType rowType = (RowType)this.physicalRowDataType.getLogicalType();
        Map<String, Object> rowMap = new HashMap();

        for(int i = 0; i < rowType.getFieldCount(); ++i) {
            String fieldName = (String)rowType.getFieldNames().get(i);
            LogicalType fieldType = rowType.getTypeAt(i);
            Object fieldValue = this.extractFieldValue(rowData, i, fieldType);
            rowMap.put(fieldName, fieldValue);
        }

        return rowMap;
    }

    private HttpRequestBase createHttpRequest(String url, String method, String body, Map<String, String> headers) {
        switch (method.toUpperCase()) {
            case "POST":
            default:
                HttpPost post = new HttpPost(url);
                if (body != null && !body.trim().isEmpty()) {
                    StringEntity entity = new StringEntity(body, "UTF-8");
                    post.setEntity(entity);
                    LOG.info("Set batch POST request body, length: {}", body.length());
                } else {
                    LOG.warn("Batch request body is empty!");
                }

                HttpHeaderUtils.setHeaders(post, headers);
                return post;
        }
    }

    private String convertRowDataToJson(RowData rowData) throws Exception {
        ObjectNode jsonNode = this.convertRowDataToObjectNode(rowData);
        return mapper.writeValueAsString(jsonNode);
    }

    private ObjectNode convertRowDataToObjectNode(RowData rowData) {
        RowType rowType = (RowType)this.physicalRowDataType.getLogicalType();
        ObjectNode jsonNode = mapper.createObjectNode();

        for(int i = 0; i < rowType.getFieldCount(); ++i) {
            String fieldName = (String)rowType.getFieldNames().get(i);
            LogicalType fieldType = rowType.getTypeAt(i);
            Object fieldValue = this.extractFieldValue(rowData, i, fieldType);
            if (fieldValue != null) {
                if (fieldValue instanceof String) {
                    jsonNode.put(fieldName, (String)fieldValue);
                } else if (fieldValue instanceof Integer) {
                    jsonNode.put(fieldName, (Integer)fieldValue);
                } else if (fieldValue instanceof Long) {
                    jsonNode.put(fieldName, (Long)fieldValue);
                } else if (fieldValue instanceof Double) {
                    jsonNode.put(fieldName, (Double)fieldValue);
                } else if (fieldValue instanceof Float) {
                    jsonNode.put(fieldName, (Float)fieldValue);
                } else if (fieldValue instanceof Boolean) {
                    jsonNode.put(fieldName, (Boolean)fieldValue);
                } else {
                    jsonNode.put(fieldName, fieldValue.toString());
                }
            } else {
                jsonNode.putNull(fieldName);
            }
        }

        return jsonNode;
    }

    private Object extractFieldValue(RowData rowData, int pos, LogicalType fieldType) {
        if (rowData.isNullAt(pos)) {
            return null;
        } else {
            // 修复：直接使用LogicalTypeRoot枚举进行switch判断
            switch (fieldType.getTypeRoot()) {
                case VARCHAR:
                case CHAR:
                    return rowData.getString(pos).toString();
                case INTEGER:
                    return rowData.getInt(pos);
                case BIGINT:
                    return rowData.getLong(pos);
                case DOUBLE:
                    return rowData.getDouble(pos);
                case FLOAT:
                    return rowData.getFloat(pos);
                case BOOLEAN:
                    return rowData.getBoolean(pos);
                case DECIMAL:
                    // 需要import org.apache.flink.table.types.logical.DecimalType;
                    DecimalType decimalType = (DecimalType) fieldType;
                    return rowData.getDecimal(pos, decimalType.getPrecision(), decimalType.getScale());
                case DATE:
                    return rowData.getInt(pos);  // DATE类型在Flink内部用int表示
                case TIME_WITHOUT_TIME_ZONE:
                    return rowData.getInt(pos);  // TIME类型用int表示毫秒
                case TIMESTAMP_WITHOUT_TIME_ZONE:
                case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                    // 需要import org.apache.flink.table.types.logical.TimestampType;
                    TimestampType timestampType = (TimestampType) fieldType;
                    return rowData.getTimestamp(pos, timestampType.getPrecision());
                case ARRAY:
                case MAP:
                case ROW:
                    // 复杂类型通常序列化为字符串
                    return rowData.getString(pos).toString();
                case BINARY:
                case VARBINARY:
                    return rowData.getBinary(pos);
                default:
                    LOG.warn("Unsupported logical type: {}, falling back to string", fieldType.getTypeRoot());
                    return rowData.getString(pos).toString();
            }
        }
    }
}