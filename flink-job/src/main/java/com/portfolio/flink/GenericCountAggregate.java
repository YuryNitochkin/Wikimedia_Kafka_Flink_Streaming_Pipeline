package com.portfolio.flink;

import org.apache.flink.api.common.functions.AggregateFunction;
import java.io.Serializable;

public class GenericCountAggregate<T> implements AggregateFunction<T, GenericCountAggregate.Accumulator, WindowedResult> {

    public static class Accumulator {
        public String key;
        public long total = 0;
        public long bot = 0;
    }

    private final SerializableExtractor<T> keyExtractor;
    private final SerializableBotChecker<T> botChecker;
    private final String metricName;

    public GenericCountAggregate(String metricName, SerializableExtractor<T> keyExtractor, SerializableBotChecker<T> botChecker) {
        this.metricName = metricName;
        this.keyExtractor = keyExtractor;
        this.botChecker = botChecker;
    }

    @Override
    public Accumulator createAccumulator() {
        return new Accumulator();
    }

    @Override
    public Accumulator add(T event, Accumulator acc) {
        if (acc.key == null) {
            acc.key = keyExtractor.extract(event);
        }
        acc.total++;
        if (botChecker.isBot(event)) {
            acc.bot++;
        }
        return acc;
    }

    @Override
    public WindowedResult getResult(Accumulator acc) {
        return new WindowedResult(metricName, acc.key, acc.total, acc.bot);
    }

    @Override
    public Accumulator merge(Accumulator a, Accumulator b) {
        a.total += b.total;
        a.bot += b.bot;
        if (a.key == null) a.key = b.key;
        return a;
    }

    public interface SerializableExtractor<T> extends Serializable {
        String extract(T event);
    }

    public interface SerializableBotChecker<T> extends Serializable {
        boolean isBot(T event);
    }
}
