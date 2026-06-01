package org.apache.flink.connector.http;

import java.util.HashSet;
import java.util.Set;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.factories.DynamicTableFactory;
import org.apache.flink.table.factories.DynamicTableSourceFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.types.logical.RowType;

public class HttpDynamicTableSourceFactory implements DynamicTableSourceFactory {
    public DynamicTableSource createDynamicTableSource(DynamicTableFactory.Context context) {
        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
        ReadableConfig config = helper.getOptions();
        helper.validate();
        RowType rowType = (RowType)context.getPhysicalRowDataType().getLogicalType();
        return new HttpDynamicTableSource(config, rowType);
    }

    public String factoryIdentifier() {
        return "http-plus";
    }

    public Set<ConfigOption<?>> requiredOptions() {
        Set<ConfigOption<?>> options = new HashSet();
        options.add(HttpConnectorOptions.URL);
        return options;
    }

    public Set<ConfigOption<?>> optionalOptions() {
        Set<ConfigOption<?>> options = new HashSet();
        options.add(HttpConnectorOptions.METHOD);
        options.add(HttpConnectorOptions.BODY);
        options.add(HttpConnectorOptions.PARAMS);
        options.add(HttpConnectorOptions.RETRY_MAX_ATTEMPTS);
        options.add(HttpConnectorOptions.RETRY_DELAY);
        options.add(HttpConnectorOptions.INTERVAL);
        options.add(HttpConnectorOptions.CONNECT_TIMEOUT);
        options.add(HttpConnectorOptions.SOCKET_TIMEOUT);
        options.add(HttpConnectorOptions.HEADERS);
        options.add(HttpConnectorOptions.CONTENT_TYPE);
        options.add(HttpConnectorOptions.AUTHORIZATION);
        options.add(HttpConnectorOptions.USER_AGENT);
        options.add(HttpConnectorOptions.FORMAT);
        // 解析开始路径等配置项
        options.add(HttpConnectorOptions.DATA_PATH);
        options.add(HttpConnectorOptions.SUCCESS_CODE_PATH);
        options.add(HttpConnectorOptions.SUCCESS_CODE_VALUE);
        options.add(HttpConnectorOptions.ERROR_MSG_PATH);
        // 展平等配置项
        options.add(HttpConnectorOptions.PARSE_MODE);
        options.add(HttpConnectorOptions.MAX_PAIRS_PER_ROW);
        options.add(HttpConnectorOptions.KEY_COLUMN_PATTERN);
        options.add(HttpConnectorOptions.VALUE_COLUMN_PATTERN);
        // 新增执行模式和流式处理json
        options.add(HttpConnectorOptions.EXECUTION_MODE);
        options.add(HttpConnectorOptions.STREAMING_PARSE);

        return options;
    }
}
