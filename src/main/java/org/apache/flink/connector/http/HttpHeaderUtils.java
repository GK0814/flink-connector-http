package org.apache.flink.connector.http;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.http.client.methods.HttpRequestBase;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class HttpHeaderUtils {
    private static final Logger LOG = LoggerFactory.getLogger(HttpHeaderUtils.class);
    private static final ObjectMapper mapper = new ObjectMapper();

    public static Map<String, String> parseHeaders(String headersJson) {
        Map<String, String> headers = new HashMap();
        if (headersJson != null && !headersJson.trim().isEmpty()) {
            try {
                Map<String, String> parsedHeaders = (Map)mapper.readValue(headersJson,new TypeReference<Map<String, String>>(){});
                headers.putAll(parsedHeaders);
                LOG.debug("Successfully parsed headers: {}", parsedHeaders);
            } catch (Exception e) {
                LOG.warn("Failed to parse headers JSON: {}, using default headers", headersJson, e);
            }

            return headers;
        } else {
            return headers;
        }
    }

    public static void setHeaders(HttpRequestBase request, Map<String, String> headers) {
        if (headers != null && !headers.isEmpty()) {
            for(Map.Entry<String, String> header : headers.entrySet()) {
                if (header.getKey() != null && header.getValue() != null) {
                    request.setHeader((String)header.getKey(), (String)header.getValue());
                    LOG.debug("Set header: {} = {}", header.getKey(), header.getValue());
                }
            }

        }
    }

    public static Map<String, String> buildHeaders(ReadableConfig config) {
        Map<String, String> headers = new HashMap();
        config.getOptional(HttpConnectorOptions.CONTENT_TYPE).ifPresent((value) -> {
            String var10000 = (String)headers.put("Content-Type", value);
        });
        config.getOptional(HttpConnectorOptions.AUTHORIZATION).ifPresent((value) -> {
            String var10000 = (String)headers.put("Authorization", value);
        });
        config.getOptional(HttpConnectorOptions.USER_AGENT).ifPresent((value) -> {
            String var10000 = (String)headers.put("User-Agent", value);
        });
        config.getOptional(HttpConnectorOptions.HEADERS).ifPresent((headersJson) -> {
            Map<String, String> jsonHeaders = parseHeaders(headersJson);
            headers.putAll(jsonHeaders);
        });
        LOG.debug("Built headers: {}", headers);
        return headers;
    }
}