package fr.maif.requests;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static fr.maif.requests.FeatureRequest.newFeatureRequest;
import static org.assertj.core.api.Assertions.assertThat;

class RejectedAdditionsTest {
    private final AtomicLong time = new AtomicLong();
    private final RejectedAdditions rejected = new RejectedAdditions(Duration.ofMinutes(1), time::get);
    private final FeatureRequest nothing = newFeatureRequest();

    @Test
    void ids_rejected_together_can_be_requested_separately() {
        rejected.add(Set.of("valid", "unknown"), Set.of("project"), "message");

        assertThat(rejected.findReason(Set.of("valid"), Set.of(), nothing)).isEmpty();
        assertThat(rejected.findReason(Set.of("valid", "unknown"), Set.of(), nothing)).isEmpty();
        assertThat(rejected.findReason(Set.of(), Set.of("project"), nothing)).isEmpty();
        assertThat(rejected.findReason(Set.of("valid", "unknown", "other"), Set.of("project"), nothing)).contains("message");
    }

    @Test
    void accepted_ids_are_not_suspect_anymore() {
        rejected.add(Set.of("valid", "unknown"), Set.of(), "message");

        assertThat(rejected.findReason(Set.of("unknown"), Set.of(), newFeatureRequest().withFeature("valid"))).contains("message");
        assertThat(rejected.findReason(Set.of("other"), Set.of(), newFeatureRequest().withFeatures("valid", "unknown"))).isEmpty();
    }

    @Test
    void rejections_are_forgotten_after_a_while() {
        rejected.add(Set.of("unknown"), Set.of(), "message");

        time.addAndGet(Duration.ofSeconds(59).toNanos());
        assertThat(rejected.findReason(Set.of("unknown"), Set.of(), nothing)).contains("message");
        time.addAndGet(Duration.ofSeconds(2).toNanos());
        assertThat(rejected.findReason(Set.of("unknown"), Set.of(), nothing)).isEmpty();
    }
}
