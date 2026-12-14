package fr.maif.requests;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Ticker;

import java.time.Duration;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Remembers for a limited time which ids Izanami refused to add to the subscription, so that an application evaluating
 * an unknown feature again and again does not open new connections each time.
 * <p>
 * Izanami does not tell which id is wrong, therefore ids rejected together are remembered together: each of them can
 * still be requested without the others.
 */
final class RejectedAdditions {
    static final Duration DEFAULT_RETRY_DELAY = Duration.ofMinutes(1L);
    private static final int MAX_SIZE = 1_000;

    /** Server message by rejected (features, projects). */
    private final Cache<Map.Entry<Set<String>, Set<String>>, String> messages;

    RejectedAdditions(Duration retryDelay, Ticker ticker) {
        this.messages = Caffeine.newBuilder()
                .expireAfterWrite(retryDelay)
                .maximumSize(MAX_SIZE)
                .ticker(ticker)
                .build();
    }

    void add(Set<String> features, Set<String> projects, String message) {
        messages.put(Map.entry(Set.copyOf(features), Set.copyOf(projects)), message);
    }

    /**
     * @param accepted ids known to be valid, they can't be the reason of a previous rejection
     * @return message of a previous rejection that implies that these ids would be rejected too, if any
     */
    Optional<String> findReason(Set<String> features, Set<String> projects, FeatureRequest accepted) {
        return messages.asMap().entrySet().stream()
                .filter(entry -> {
                    var suspectFeatures = minus(entry.getKey().getKey(), accepted.features.keySet());
                    var suspectProjects = minus(entry.getKey().getValue(), accepted.projects);
                    return !(suspectFeatures.isEmpty() && suspectProjects.isEmpty())
                            && features.containsAll(suspectFeatures)
                            && projects.containsAll(suspectProjects);
                })
                .map(Map.Entry::getValue)
                .findFirst();
    }

    private static Set<String> minus(Set<String> ids, Set<String> toRemove) {
        var result = new HashSet<>(ids);
        result.removeAll(toRemove);
        return result;
    }
}
