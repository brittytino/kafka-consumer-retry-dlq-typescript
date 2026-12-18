package dev.tinobritty.pipeline;

import java.util.LinkedHashMap;
import java.util.Map;

/** Bounded LRU set of event ids. State is lost on restart. */
public final class InMemoryDedupStore implements DedupStore {
    private final Map<String, Boolean> ids;

    public InMemoryDedupStore(int capacity) {
        if (capacity < 1) {
            throw new IllegalArgumentException("capacity must be >= 1");
        }
        this.ids = new LinkedHashMap<>(16, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
                return size() > capacity;
            }
        };
    }

    @Override
    public synchronized boolean seen(String eventId) {
        return ids.get(eventId) != null;
    }

    @Override
    public synchronized void markProcessed(String eventId) {
        ids.put(eventId, Boolean.TRUE);
    }
}
