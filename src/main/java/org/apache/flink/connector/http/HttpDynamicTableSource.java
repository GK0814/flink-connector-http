package org.apache.flink.connector.http;

import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceFunctionProvider;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;

public class HttpDynamicTableSource implements ScanTableSource {
    private final ReadableConfig config;
    private final RowType rowType;

    public HttpDynamicTableSource(ReadableConfig config, RowType rowType) {
        this.config = config;
        this.rowType = rowType;
    }

    public ChangelogMode getChangelogMode() {
        return ChangelogMode.newBuilder().addContainedKind(RowKind.INSERT).build();
    }

    public ScanTableSource.ScanRuntimeProvider getScanRuntimeProvider(ScanTableSource.ScanContext runtimeProviderContext) {
        HttpSourceFunction sourceFunction = new HttpSourceFunction(this.config, this.rowType);
        SourceFunctionProvider sourceFunctionProvider = SourceFunctionProvider.of(sourceFunction, false);
        return sourceFunctionProvider;
    }

    public DynamicTableSource copy() {
        return new HttpDynamicTableSource(this.config, this.rowType);
    }

    public String asSummaryString() {
        return "HTTP Table Source";
    }
}
