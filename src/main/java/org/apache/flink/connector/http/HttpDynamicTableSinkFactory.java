package org.apache.flink.connector.http;

import java.util.HashSet;
import java.util.Set;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.factories.DynamicTableFactory;
import org.apache.flink.table.factories.DynamicTableSinkFactory;
import org.apache.flink.table.factories.FactoryUtil;

public class HttpDynamicTableSinkFactory implements DynamicTableSinkFactory {
    public DynamicTableSink createDynamicTableSink(DynamicTableFactory.Context context) {
        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
        ReadableConfig config = helper.getOptions();
        helper.validate();
        return new HttpDynamicTableSink(config, context.getPhysicalRowDataType());
    }

    public String factoryIdentifier() {
        return "http";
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
        options.add(HttpConnectorOptions.BODY_TEMPLATE);
        options.add(HttpConnectorOptions.BODY_USE_ROW_DATA);
        options.add(HttpConnectorOptions.RETRY_MAX_ATTEMPTS);
        options.add(HttpConnectorOptions.RETRY_DELAY);
        options.add(HttpConnectorOptions.CONNECT_TIMEOUT);
        options.add(HttpConnectorOptions.SOCKET_TIMEOUT);
        options.add(HttpConnectorOptions.HEADERS);
        options.add(HttpConnectorOptions.CONTENT_TYPE);
        options.add(HttpConnectorOptions.AUTHORIZATION);
        options.add(HttpConnectorOptions.USER_AGENT);
        options.add(HttpConnectorOptions.FORMAT);
        options.add(HttpConnectorOptions.BATCH_SIZE);
        options.add(HttpConnectorOptions.BATCH_INTERVAL);
        return options;
    }
}
