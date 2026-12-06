package com.portfolio.flink;

import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

public class AddWindowTimeFunction extends ProcessWindowFunction<WindowedResult, WindowedResult, String, TimeWindow> {

    @Override
    public void process(String key, Context context, Iterable<WindowedResult> elements, Collector<WindowedResult> out) {
        WindowedResult result = elements.iterator().next();
        result.windowStart = context.window().getStart();
        result.windowEnd = context.window().getEnd();
        out.collect(result);
    }
}
