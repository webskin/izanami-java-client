package fr.maif.requests;

import com.github.benmanes.caffeine.cache.Ticker;
import fr.maif.ClientConfiguration;
import fr.maif.FeatureCacheConfiguration;
import fr.maif.FeatureClientErrorStrategy;
import fr.maif.IzanamiClient;
import fr.maif.errors.IzanamiException;
import fr.maif.features.results.IzanamiResult;
import fr.maif.features.values.BooleanCastStrategy;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static fr.maif.requests.FeatureRequest.newFeatureRequest;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * Izanami rejects a whole subscription as soon as one of its ids is unknown. This must only affect the faulty request.
 */
class SSERejectedSubscriptionTest {
    private static final int SHORT_URL = 10;
    private static final int DEFAULT_URL = 1_800;
    /** Much longer than what tests wait for: an answer that comes from the timeout is a failure. */
    private static final Duration CALL_TIMEOUT = Duration.ofSeconds(20);

    private StreamingIzanami izanami;
    private IzanamiClient client;

    @BeforeEach
    void start() throws IOException {
        izanami = new StreamingIzanami()
                .withFeature("f1", "default", false)
                .withFeature("f2", "default", true)
                .withFeature("g1", "good", true);
    }

    @AfterEach
    void stop() {
        if (client != null) {
            client.close().join();
        }
        izanami.close();
    }

    private IzanamiConnectionInformation connection() {
        return IzanamiConnectionInformation.connectionInformation()
                .withUrl(izanami.url()).withClientId("client").withClientSecret("secret");
    }

    private void createClient(int maxUrlSize, String... preloaded) {
        client = IzanamiClient.newBuilder(connection())
                .withCacheConfiguration(FeatureCacheConfiguration.newBuilder().shouldUseServerSentEvent(true).build())
                .withErrorStrategy(FeatureClientErrorStrategy.defaultValueStrategy(false, "fallback", null))
                .withCallTimeout(CALL_TIMEOUT)
                .withMaxUrlSize(maxUrlSize)
                .withPreloadedFeatures(preloaded)
                .build();
    }

    private static <T> T quickly(CompletableFuture<T> future) {
        try {
            return future.get(5, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            throw new IllegalStateException(e.getCause());
        } catch (Exception e) {
            throw new AssertionError("No quick answer", e);
        }
    }

    private IzanamiResult query(FeatureRequest request) {
        return quickly(client.featureValues(request));
    }

    private void checkValue(String feature, boolean expected) {
        var result = query(newFeatureRequest().withFeature(feature));
        assertThat(result.results.get(feature)).isInstanceOf(IzanamiResult.Success.class);
        assertThat(result.booleanValue(feature)).isEqualTo(expected);
    }

    private void checkUnknownFeature(String feature) {
        var result = query(newFeatureRequest().withFeature(feature));
        assertThat(result.results.get(feature)).isInstanceOf(IzanamiResult.Error.class);
        assertThat(result.stringValue(feature)).isEqualTo("fallback");
    }

    private void checkRejected(FeatureRequest request) {
        assertThatThrownBy(() -> query(request))
                .hasRootCauseInstanceOf(IzanamiException.class)
                .hasRootCauseMessage(StreamingIzanami.MESSAGE);
    }

    private void awaitSubscription(String subscription) {
        await().atMost(Duration.ofSeconds(5)).until(() -> izanami.lastSubscription().equals(subscription));
    }

    private void checkLiveUpdate(String feature, boolean active) {
        izanami.update(feature, active);
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> checkValue(feature, active));
    }

    private void checkClientStillWorks() {
        awaitSubscription("f1|");
        checkValue("f1", false);
        checkLiveUpdate("f1", true);
        checkValue("f2", true);
        assertThat(izanami.lastSubscription()).isEqualTo("f1,f2|");
        assertThat(query(newFeatureRequest().withProject("good")).results).containsOnlyKeys("g1");
        assertThat(izanami.lastSubscription()).isEqualTo("f1,f2|good");
        checkLiveUpdate("f1", false);
        checkLiveUpdate("f2", false);
        checkLiveUpdate("g1", false);
    }

    private void checkUnknownProject(int maxUrlSize) {
        createClient(maxUrlSize, "f1");
        quickly(client.isLoaded());

        checkRejected(newFeatureRequest().withProject("unknown"));

        checkClientStillWorks();
        assertThat(izanami.subscriptions()).containsExactly("f1|", "f1|unknown", "f1|", "f1,f2|", "f1,f2|good");
        assertThat(izanami.methods()).containsOnly(maxUrlSize == SHORT_URL ? "POST" : "GET");
    }

    @Test
    void recovers_from_an_unknown_project() {
        checkUnknownProject(DEFAULT_URL);
    }

    @Test
    void recovers_from_an_unknown_project_url_too_long() {
        checkUnknownProject(SHORT_URL);
    }

    private void checkUnknownFeature(int maxUrlSize) {
        createClient(maxUrlSize, "f1");
        quickly(client.isLoaded());

        checkUnknownFeature("unknown");

        checkClientStillWorks();
        assertThat(izanami.subscriptions()).containsExactly("f1|", "f1,unknown|", "f1|", "f1,f2|", "f1,f2|good");
        assertThat(izanami.methods()).containsOnly(maxUrlSize == SHORT_URL ? "POST" : "GET");
    }

    @Test
    void recovers_from_an_unknown_feature() {
        checkUnknownFeature(DEFAULT_URL);
    }

    @Test
    void recovers_from_an_unknown_feature_url_too_long() {
        checkUnknownFeature(SHORT_URL);
    }

    @Test
    void recovers_when_the_very_first_request_is_rejected() {
        createClient(DEFAULT_URL);
        checkRejected(newFeatureRequest().withProject("unknown"));
        checkUnknownFeature("unknown");
        awaitSubscription("|");

        checkValue("f1", false);
        checkClientStillWorks();
    }

    @Test
    void valid_features_of_a_rejected_preload_are_loaded_on_first_request() {
        createClient(DEFAULT_URL, "f1", "unknown");
        quickly(client.isLoaded());
        awaitSubscription("|");

        checkValue("f1", false);
        checkClientStillWorks();
    }

    @Test
    void applies_error_strategies_when_valid_and_unknown_features_are_mixed() {
        createClient(DEFAULT_URL, "f1");
        quickly(client.isLoaded());

        var mixed = newFeatureRequest().withFeatures("f1", "f2")
                .withFeature(SpecificFeatureRequest.feature("unknown")
                        .withErrorStrategy(FeatureClientErrorStrategy.defaultValueStrategy(true, "specific", null)));
        var result = query(mixed);
        assertThat(result.results).containsOnlyKeys("f1", "f2", "unknown");
        assertThat(result.results.get("f1")).isInstanceOf(IzanamiResult.Success.class);
        assertThat(result.results.get("f2")).isInstanceOf(IzanamiResult.Error.class);
        assertThat(result.stringValue("f2")).isEqualTo("fallback");
        assertThat(result.results.get("unknown")).isInstanceOf(IzanamiResult.Error.class);
        assertThat(result.stringValue("unknown")).isEqualTo("specific");

        awaitSubscription("f1|");
        // f2 was only rejected because of the other one
        checkValue("f2", true);
        result = query(mixed);
        assertThat(result.results.get("f2")).isInstanceOf(IzanamiResult.Success.class);
        assertThat(result.results.get("unknown")).isInstanceOf(IzanamiResult.Error.class);
        assertThat(izanami.subscriptions()).containsExactly("f1|", "f1,f2,unknown|", "f1|", "f1,f2|");
    }

    @Test
    void a_feature_known_to_be_unknown_does_not_prevent_loading_the_others() {
        createClient(DEFAULT_URL, "f1");
        checkUnknownFeature("unknown");

        var result = query(newFeatureRequest().withFeatures("f2", "unknown"));
        assertThat(result.results.get("f2")).isInstanceOf(IzanamiResult.Success.class);
        assertThat(result.results.get("unknown")).isInstanceOf(IzanamiResult.Error.class);
        result = query(newFeatureRequest().withProject("good").withFeature("unknown"));
        assertThat(result.results).containsOnlyKeys("g1", "unknown");
        assertThat(result.results.get("g1")).isInstanceOf(IzanamiResult.Success.class);
    }

    @Test
    void fails_when_a_new_project_is_rejected_whatever_the_rest_of_the_request_is() {
        createClient(DEFAULT_URL, "f1");
        quickly(client.isLoaded());

        checkRejected(newFeatureRequest().withProjects("good", "unknown").withFeatures("f1", "f2"));
        checkRejected(newFeatureRequest().withProjects("good").withFeatures("missing"));

        checkClientStillWorks();
    }

    @Test
    void keeps_changes_made_while_the_subscription_was_being_restored() {
        createClient(DEFAULT_URL, "f1");
        quickly(client.isLoaded());
        izanami.holdEvaluations();
        var rejected = client.featureValues(newFeatureRequest().withProject("unknown"));
        awaitSubscription("f1|unknown");
        // No stream is registered yet, therefore this update is not sent to anyone
        izanami.disconnectClients();
        izanami.update("f1", true);
        izanami.releaseEvaluations();

        assertThatThrownBy(() -> quickly(rejected)).hasRootCauseInstanceOf(IzanamiException.class);
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> checkValue("f1", true));
    }

    private void checkConcurrentRequests(FeatureRequest first, String firstSubscription,
                                         FeatureRequest second, String secondSubscription,
                                         Runnable checks) {
        createClient(DEFAULT_URL, "f1");
        quickly(client.isLoaded());
        izanami.holdEvaluations();
        var firstResult = client.featureValues(first);
        awaitSubscription(firstSubscription);
        var secondResult = client.featureValues(second);
        awaitSubscription(secondSubscription);
        izanami.releaseEvaluations();

        var valid = first.projects.isEmpty() ? firstResult : secondResult;
        var faulty = first.projects.isEmpty() ? secondResult : firstResult;
        assertThat(quickly(valid).results.get("f2")).isInstanceOf(IzanamiResult.Success.class);
        assertThatThrownBy(() -> quickly(faulty)).hasRootCauseInstanceOf(IzanamiException.class);
        checks.run();
    }

    @Test
    void a_valid_request_started_while_the_faulty_one_is_pending_succeeds() {
        checkConcurrentRequests(
                newFeatureRequest().withProject("unknown"), "f1|unknown",
                newFeatureRequest().withFeature("f2"), "f1,f2|unknown",
                () -> {
                    awaitSubscription("f1,f2|");
                    checkLiveUpdate("f1", true);
                    checkLiveUpdate("f2", false);
                });
    }

    @Test
    void a_valid_request_pending_when_the_faulty_one_starts_succeeds() {
        checkConcurrentRequests(
                newFeatureRequest().withFeature("f2"), "f1,f2|",
                newFeatureRequest().withProject("unknown"), "f1,f2|unknown",
                () -> {
                    awaitSubscription("f1,f2|");
                    checkLiveUpdate("f1", true);
                    checkLiveUpdate("f2", false);
                });
    }

    @Test
    void an_error_received_after_the_initial_state_changes_nothing() {
        izanami.withFeature("d1", "deleted", true);
        createClient(DEFAULT_URL, "f1");
        quickly(client.isLoaded());
        assertThat(query(newFeatureRequest().withProject("deleted")).results).containsOnlyKeys("d1");
        izanami.deleteProjectSilently("deleted");

        izanami.refresh();

        checkLiveUpdate("f1", true);
        assertThat(query(newFeatureRequest().withProject("deleted")).results).containsOnlyKeys("d1");
        assertThat(izanami.subscriptions()).containsExactly("f1|", "f1|deleted");
    }

    @Test
    void live_updates_continue_when_the_accepted_subscription_is_not_valid_anymore() {
        izanami.withFeature("d1", "deleted", true);
        createClient(DEFAULT_URL, "f1");
        quickly(client.isLoaded());
        query(newFeatureRequest().withProject("deleted"));
        izanami.deleteProjectSilently("deleted");

        // Izanami now rejects everything, including the restored subscription
        checkUnknownFeature("f2");

        awaitSubscription("f1|deleted");
        checkValue("f1", false);
        checkLiveUpdate("f1", true);
        assertThat(izanami.subscriptions()).containsExactly("f1|", "f1|deleted", "f1,f2|deleted", "f1|deleted");
    }

    @Test
    void a_deleted_feature_does_not_prevent_loading_new_ones() {
        createClient(DEFAULT_URL, "f1", "f2");
        quickly(client.isLoaded());

        izanami.delete("f2");
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> checkUnknownFeature("f2"));

        assertThat(query(newFeatureRequest().withProject("good")).results).containsOnlyKeys("g1");
        assertThat(izanami.subscriptions()).containsExactly("f1,f2|", "f1|good");
    }

    @Test
    void repeated_faulty_requests_do_not_open_new_connections() {
        createClient(DEFAULT_URL, "f1");
        quickly(client.isLoaded());
        for (int i = 0; i < 50; i++) {
            checkUnknownFeature("unknown");
            checkRejected(newFeatureRequest().withProject("unknown"));
        }
        awaitSubscription("f1|");
        assertThat(izanami.subscriptions()).hasSizeLessThanOrEqualTo(5);
        checkLiveUpdate("f1", true);
    }

    @Test
    void concurrent_identical_faulty_requests_are_all_answered() {
        createClient(DEFAULT_URL, "f1");
        quickly(client.isLoaded());
        var answers = new CompletableFuture<?>[50];
        for (int i = 0; i < answers.length; i++) {
            answers[i] = CompletableFuture.supplyAsync(() -> client.featureValues(newFeatureRequest().withFeature("unknown")))
                    .thenCompose(answer -> answer);
        }
        quickly(CompletableFuture.allOf(answers));
        checkClientStillWorks();
    }

    @Test
    void a_rejected_feature_is_requested_again_after_a_while() {
        var time = new AtomicLong();
        Ticker ticker = time::get;
        var configuration = new ClientConfiguration(connection(), FeatureClientErrorStrategy.nullValueStrategy(),
                FeatureCacheConfiguration.newBuilder().shouldUseServerSentEvent(true).build(), null, CALL_TIMEOUT,
                BooleanCastStrategy.LAX, DEFAULT_URL);
        var service = new SSEFeatureService(configuration,
                new RejectedAdditions(RejectedAdditions.DEFAULT_RETRY_DELAY, ticker));
        try {
            var request = newFeatureRequest().withFeature("later");
            assertThat(quickly(service.featureValues(request)).results.get("later")).isInstanceOf(IzanamiResult.Error.class);
            izanami.withFeature("later", "default", true);
            assertThat(quickly(service.featureValues(request)).results.get("later")).isInstanceOf(IzanamiResult.Error.class);

            time.addAndGet(RejectedAdditions.DEFAULT_RETRY_DELAY.plusSeconds(1).toNanos());

            assertThat(quickly(service.featureValues(request)).results.get("later")).isInstanceOf(IzanamiResult.Success.class);
        } finally {
            service.disconnect().join();
        }
    }
}
