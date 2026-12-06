package com.portfolio.flink;

import java.time.Instant;

public class WindowedResult {
    public String metricType;
    public String metricKey;
    public long totalCount;
    public long botCount;
    public long windowStart;
    public long windowEnd;

    public WindowedResult() {}

    public WindowedResult(String metricType, String metricKey, long totalCount, long botCount) {
        this.metricType = metricType;
        this.metricKey = metricKey;
        this.totalCount = totalCount;
        this.botCount = botCount;
    }

    @Override
    public String toString() {
        return "[" + Instant.ofEpochMilli(windowStart) + " - " + Instant.ofEpochMilli(windowEnd) + "] "
                + metricType + " | key=" + metricKey + ", total=" + totalCount + ", bot=" + botCount;
    }
}
