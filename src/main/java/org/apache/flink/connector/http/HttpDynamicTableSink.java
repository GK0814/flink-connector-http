package org.apache.flink.connector.http;

import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.sink.SinkFunctionProvider;
import org.apache.flink.table.types.DataType;

public class HttpDynamicTableSink implements DynamicTableSink {
    private final ReadableConfig config;
    private final DataType physicalRowDataType;

    public HttpDynamicTableSink(ReadableConfig config, DataType physicalRowDataType) {
        this.config = config;
        this.physicalRowDataType = physicalRowDataType;
    }

    public ChangelogMode getChangelogMode(ChangelogMode requestedMode) {
        return ChangelogMode.insertOnly();
    }

    public DynamicTableSink.SinkRuntimeProvider getSinkRuntimeProvider(DynamicTableSink.Context context) {
        HttpSinkFunction sinkFunction = new HttpSinkFunction(this.config, this.physicalRowDataType);
        return SinkFunctionProvider.of(sinkFunction, 1);
    }

    public DynamicTableSink copy() {
        return new HttpDynamicTableSink(this.config, this.physicalRowDataType);
    }

    public String asSummaryString() {
        return "HTTP Table Sink";
    }
}
