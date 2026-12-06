package com.portfolio.flink;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.serialization.AbstractDeserializationSchema;

import java.io.IOException;

public class WikimediaEventDeserializer extends AbstractDeserializationSchema<WikimediaEvent> {

    private transient ObjectMapper objectMapper;

    @Override
    public void open(InitializationContext context) {
        objectMapper = new ObjectMapper();
    }

    @Override
    public WikimediaEvent deserialize(byte[] message) throws IOException {
        return objectMapper.readValue(message, WikimediaEvent.class);
    }
}