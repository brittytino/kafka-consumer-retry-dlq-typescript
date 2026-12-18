package dev.tinobritty.pipeline;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;

/** JSON (de)serialisation for {@link Event}. Decoding problems are permanent failures. */
public final class EventCodec {
    private static final ObjectMapper MAPPER =
            new ObjectMapper().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    private EventCodec() {}

    public static String encode(Event event) {
        try {
            return MAPPER.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("cannot encode event " + event.id(), e);
        }
    }

    public static Event decode(String json) {
        if (json == null) {
            throw new PermanentFailure("null record value");
        }
        final Event event;
        try {
            event = MAPPER.readValue(json, Event.class);
        } catch (JsonProcessingException e) {
            throw new PermanentFailure("malformed JSON: " + e.getOriginalMessage(), e);
        }
        if (event == null || event.id() == null || event.id().isBlank()) {
            throw new PermanentFailure("event has no id");
        }
        return event;
    }
}
