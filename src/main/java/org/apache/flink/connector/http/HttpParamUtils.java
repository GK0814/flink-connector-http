package org.apache.flink.connector.http;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.UnsupportedEncodingException;
import java.net.URLEncoder;
import java.util.HashMap;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class HttpParamUtils {
    private static final Logger LOG = LoggerFactory.getLogger(HttpParamUtils.class);
    private static final ObjectMapper mapper = new ObjectMapper();

    public static Map<String, String> parseParams(String paramsJson) {
        Map<String, String> params = new HashMap();
        if (paramsJson != null && !paramsJson.trim().isEmpty()) {
            try {
                Map<String, String> parsedParams = (Map)mapper.readValue(paramsJson, new TypeReference<Map<String, String>>(){});
                params.putAll(parsedParams);
                LOG.debug("Successfully parsed params: {}", parsedParams);
            } catch (Exception e) {
                LOG.warn("Failed to parse params JSON: {}", paramsJson, e);
            }

            return params;
        } else {
            return params;
        }
    }

    public static String buildUrlWithParams(String baseUrl, Map<String, String> params) {
        if (params != null && !params.isEmpty()) {
            StringBuilder urlBuilder = new StringBuilder(baseUrl);
            if (!baseUrl.contains("?")) {
                urlBuilder.append("?");
            } else if (!baseUrl.endsWith("?") && !baseUrl.endsWith("&")) {
                urlBuilder.append("&");
            }

            boolean firstParam = true;

            for(Map.Entry<String, String> param : params.entrySet()) {
                if (param.getKey() != null && param.getValue() != null) {
                    if (!firstParam) {
                        urlBuilder.append("&");
                    }

                    try {
                        String encodedKey = URLEncoder.encode((String)param.getKey(), "UTF-8");
                        String encodedValue = URLEncoder.encode((String)param.getValue(), "UTF-8");
                        urlBuilder.append(encodedKey).append("=").append(encodedValue);
                        firstParam = false;
                    } catch (UnsupportedEncodingException e) {
                        LOG.warn("Failed to encode parameter: {}={}", new Object[]{param.getKey(), param.getValue(), e});
                    }
                }
            }

            String finalUrl = urlBuilder.toString();
            LOG.debug("Built URL with params: {}", finalUrl);
            return finalUrl;
        } else {
            return baseUrl;
        }
    }

    public static String buildRequestBody(String bodyTemplate, Map<String, Object> rowData) {
        if (bodyTemplate != null && !bodyTemplate.trim().isEmpty()) {
            String result = bodyTemplate;

            for(Map.Entry<String, Object> entry : rowData.entrySet()) {
                String placeholder = "${" + (String)entry.getKey() + "}";
                String value = entry.getValue() != null ? entry.getValue().toString() : "";
                result = result.replace(placeholder, value);
            }

            LOG.debug("Built request body from template: {}", result);
            return result;
        } else {
            return null;
        }
    }
}
