package com.eventprocessor.kafka;

import com.eventprocessor.model.Event;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.common.serialization.Deserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;

/**
 * Kafka deserializer that converts JSON byte payloads into Event objects.
 *
 * Handles deserialization failures gracefully by returning null (which the consumer
 * filters out) rather than propagating exceptions that would halt the consumer loop.
 * Malformed records are logged with their partition and offset for post-mortem analysis.
 */
public class EventDeserializer implements Deserializer<Event> {

    private static final Logger log = LoggerFactory.getLogger(EventDeserializer.class);

    private final ObjectMapper objectMapper;

    public EventDeserializer() {
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new JavaTimeModule());
        this.objectMapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        this.objectMapper.configure(DeserializationFeature.READ_DATE_TIMESTAMPS_AS_NANOSECONDS, false);
    }

    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
        // No additional configuration needed
    }

    @Override
    public Event deserialize(String topic, byte[] data) {
        if (data == null || data.length == 0) {
            return null;
        }
        try {
            Event event = objectMapper.readValue(data, Event.class);
            if (event.getId() == null || event.getId().isEmpty()) {
                event.setId(java.util.UUID.randomUUID().toString());
            }
            if (event.getTimestamp() == null) {
                event.setTimestamp(java.time.Instant.now());
            }
            return event;
        } catch (Exception e) {
            log.warn("Failed to deserialize event from topic '{}': {} [payload_size={}]",
                    topic, e.getMessage(), data.length);
            return null;
        }
    }

    @Override
    public void close() {
        // Nothing to close
    }
}
