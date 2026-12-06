package com.portfolio.flink;

import org.apache.flink.api.common.functions.AggregateFunction;

public class LengthDeltaAggregate implements AggregateFunction<WikimediaEvent, LengthDeltaAggregate.Accumulator, WindowedResult> {

    public static class Accumulator {
        public long totalDelta = 0;
        public long botDelta = 0;
    }

    @Override
    public Accumulator createAccumulator() {
        return new Accumulator();
    }

    @Override
    public Accumulator add(WikimediaEvent event, Accumulator acc) {
        long delta = event.getLength().newLength - event.getLength().oldLength;
        acc.totalDelta += delta;
        if (event.isBot()) {
            acc.botDelta += delta;
        }
        return acc;
    }

    @Override
    public WindowedResult getResult(Accumulator acc) {
        return new WindowedResult("LENGTH_DELTA", "ALL", acc.totalDelta, acc.botDelta);
    }

    @Override
    public Accumulator merge(Accumulator a, Accumulator b) {
        a.totalDelta += b.totalDelta;
        a.botDelta += b.botDelta;
        return a;
    }
}
