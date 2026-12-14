package fr.maif.requests;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Ticker;
import fr.maif.ClientConfiguration;
import fr.maif.errors.IzanamiException;
import fr.maif.features.Feature;
import fr.maif.features.results.IzanamiResult;
import fr.maif.features.results.IzanamiResult.Result;
import fr.maif.requests.events.IzanamiEvent;
import fr.maif.requests.events.SSEClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;

public class SSEFeatureService implements FeatureService {
    private static final Logger LOGGER = LoggerFactory.getLogger(SSEFeatureService.class);
    private final SSEClient sseClient;
    private final Cache<String, Feature<?>> cache;
    private final RejectedAdditions rejectedAdditions;

    /**
     * Guards writes to the fields below. Nothing blocking must be done while holding it, and futures exposed to
     * callers must be completed after releasing it, since their continuations can be arbitrary code.
     */
    private final Object lock = new Object();
    /** Accepted scope and pending additions. Read without lock, therefore never modified once assigned. */
    private volatile FeatureRequest scope = FeatureRequest.newFeatureRequest();
    /** Last scope accepted by Izanami, this is what we go back to when an addition is rejected. */
    private FeatureRequest acceptedScope = scope;
    /** Additions that Izanami neither accepted nor rejected yet, oldest first. */
    private final List<Addition> pendingAdditions = new ArrayList<>();
    /** Events of any other subscription are stale. */
    private volatile Subscription currentSubscription;

    private FetchFeatureService underlying;
    private ClientConfiguration configuration;

    public SSEFeatureService(ClientConfiguration clientConfiguration) {
        this(clientConfiguration, new RejectedAdditions(RejectedAdditions.DEFAULT_RETRY_DELAY, Ticker.systemTicker()));
    }

    SSEFeatureService(ClientConfiguration clientConfiguration, RejectedAdditions rejectedAdditions) {
        this.rejectedAdditions = rejectedAdditions;
        this.configuration = clientConfiguration;
        this.sseClient = new SSEClient(clientConfiguration);
        this.cache = Caffeine.newBuilder().build();
        this.underlying = new FetchFeatureService(clientConfiguration);
    }

    private void processEvent(IzanamiEvent event) {
        LOGGER.debug("Processing event {}", event);
        if (event instanceof IzanamiEvent.FeatureStates) {
            var featureStates = (IzanamiEvent.FeatureStates) event;
            // Don't empty the cache first: features that are still there must remain readable at any time.
            cache.asMap().keySet().retainAll(featureStates.features.keySet());
            featureStates.features.forEach(cache::put);
            LOGGER.debug("Done updating cache with feature states");
        } else if (event instanceof IzanamiEvent.FeatureCreated) {
            var featureCreated = (IzanamiEvent.FeatureCreated) event;
            cache.put(featureCreated.feature.id, featureCreated.feature);
        } else if (event instanceof IzanamiEvent.FeatureUpdated) {
            var featureUpdated = (IzanamiEvent.FeatureUpdated) event;
            cache.put(featureUpdated.feature.id, featureUpdated.feature);
        } else if (event instanceof IzanamiEvent.FeatureDeleted) {
            String id = ((IzanamiEvent.FeatureDeleted) event).feature;
            cache.invalidate(id);
            forgetDeletedFeature(id);
        }
    }

    /**
     * Izanami would reject any new subscription containing a deleted feature, whatever the other ids are.
     */
    private void forgetDeletedFeature(String id) {
        if (!acceptedScope.features.containsKey(id)) {
            return;
        }
        acceptedScope = acceptedScope.copy();
        acceptedScope.features.remove(id);
        scope = extend(acceptedScope, pendingAdditions);
        rejectedAdditions.add(Set.of(id), Set.of(), "Feature " + id + " has been deleted");
    }

    /**
     * Ids that a request needs to add to the subscription.
     */
    private static final class Addition {
        private final FeatureRequest request;
        private final Set<SpecificFeatureRequest> features;
        private final Set<String> featureIds;
        private final Set<String> projects;
        private final Function<IzanamiEvent.FeatureStates, Map<String, Result>> reader;
        private final CompletableFuture<Map<String, Result>> answer = new CompletableFuture<>();

        private Addition(FeatureRequest request, Set<SpecificFeatureRequest> features, Set<String> projects,
                         Function<IzanamiEvent.FeatureStates, Map<String, Result>> reader) {
            // Requests are mutable, and this one may be used again after the caller got its answer
            this.request = request.copy();
            this.features = features;
            this.featureIds = features.stream().map(f -> f.feature).collect(Collectors.toSet());
            this.projects = projects;
            this.reader = reader;
        }

        private void accept(IzanamiEvent.FeatureStates states) {
            if (answer.isDone()) {
                return;
            }
            try {
                answer.complete(reader.apply(states));
            } catch (RuntimeException error) {
                answer.completeExceptionally(error);
            }
        }

        /**
         * Requested features have an error strategy to apply, but nothing would distinguish a rejected project from
         * an empty one.
         */
        private void reject(String reason) {
            if (projects.isEmpty()) {
                answer.complete(new HashMap<>());
            } else {
                answer.completeExceptionally(new IzanamiException(reason));
            }
        }
    }

    /**
     * What is asked to Izanami by a connection, and by its automatic reconnections.
     */
    private static final class Subscription {
        private final FeatureRequest scope;
        private final List<Addition> additions;
        private boolean accepted = false;

        private Subscription(FeatureRequest scope, List<Addition> additions) {
            this.scope = scope;
            this.additions = additions;
        }

        private boolean addsProjects() {
            return additions.stream().anyMatch(addition -> !addition.projects.isEmpty());
        }
    }

    private static FeatureRequest extend(FeatureRequest base, List<Addition> additions) {
        var result = base;
        for (Addition addition : additions) {
            var request = addition.request;
            result = result.copy()
                    .withSpecificFeatures(addition.features)
                    .withProjects(addition.projects)
                    .withContext(request.context.orElse(null))
                    .withGroups(request.groups)
                    .withUser(request.user)
                    .withPayload(request.payload.orElse(null));
        }
        return result;
    }

    private CompletableFuture<Map<String, Result>> subscribeTo(
            FeatureRequest request, Set<SpecificFeatureRequest> missingFeatures, Set<String> missingProjects,
            Function<IzanamiEvent.FeatureStates, Map<String, Result>> reader) {
        List<Runnable> afterUnlock = new ArrayList<>();
        Addition addition;
        synchronized (lock) {
            // Features known to be wrong by themselves must not prevent the other ones from being loaded
            var features = missingFeatures.stream()
                    .filter(f -> rejectedAdditions.findReason(Set.of(f.feature), Set.of(), acceptedScope).isEmpty())
                    .collect(Collectors.toSet());
            if (features.isEmpty() && missingProjects.isEmpty()) {
                LOGGER.debug("Izanami recently rejected all missing features, not requesting them again for now");
                return CompletableFuture.completedFuture(new HashMap<>());
            }
            addition = new Addition(request, features, missingProjects, reader);
            var reason = rejectedAdditions.findReason(addition.featureIds, addition.projects, acceptedScope);
            if (reason.isPresent()) {
                LOGGER.debug("Izanami recently rejected these ids, not requesting them again for now: {}", reason.get());
                addition.reject(reason.get());
                return addition.answer;
            }
            Duration timeout = request.getTimeout().orElse(configuration.callTimeout);
            addition.answer.completeOnTimeout(new HashMap<>(), timeout.getSeconds(), TimeUnit.SECONDS);
            pendingAdditions.add(addition);
            connect(pendingAdditions, afterUnlock);
        }
        afterUnlock.forEach(Runnable::run);
        return addition.answer;
    }

    /**
     * Replace current subscription by accepted scope and given additions. Must be called with the lock.
     */
    private void connect(List<Addition> additions, List<Runnable> afterUnlock) {
        scope = extend(acceptedScope, pendingAdditions);
        var subscription = new Subscription(extend(acceptedScope, additions), List.copyOf(additions));
        currentSubscription = subscription;
        var connection = sseClient.reconnectWith(subscription.scope, (connId, evtId, event) -> onEvent(subscription, event));
        afterUnlock.add(() -> connection.exceptionally(e -> {
            // On intentional cancellation (disconnect() during reconnect), additions are not answered with an empty
            // map: the new connection's FEATURE_STATES event can still deliver real data.
            // completeOnTimeout acts as safety net.
            if (e instanceof CancellationException ||
                    (e.getCause() instanceof CancellationException)) {
                LOGGER.debug("SSE reconnection cancelled previous connection");
                return null;
            }
            LOGGER.error("Received exception while requesting missing features", e);
            if (subscription == currentSubscription) {
                subscription.additions.forEach(addition -> addition.answer.complete(new HashMap<>()));
            }
            return null;
        }));
    }

    private void onEvent(Subscription subscription, IzanamiEvent event) {
        List<Runnable> afterUnlock = new ArrayList<>();
        synchronized (lock) {
            if (subscription != currentSubscription) {
                return;
            }
            LOGGER.debug("Received {} event in client", event.getClass().getSimpleName());
            if (event instanceof IzanamiEvent.EvaluationError) {
                onEvaluationError(subscription, ((IzanamiEvent.EvaluationError) event).message, afterUnlock);
            } else if (event instanceof IzanamiEvent.FeatureStates && !subscription.accepted) {
                onInitialStates(subscription, (IzanamiEvent.FeatureStates) event, afterUnlock);
            } else if (subscription.accepted || !subscription.addsProjects()) {
                // For new projects, the initial snapshot supersedes preceding events; keep the old cache untouched
                // until validation.
                processEvent(event);
            }
        }
        afterUnlock.forEach(Runnable::run);
    }

    private void onInitialStates(Subscription subscription, IzanamiEvent.FeatureStates states, List<Runnable> afterUnlock) {
        if (subscription.addsProjects() && states.features.values().stream().anyMatch(feature -> {
            Optional<String> projectId = feature.projectId;
            return projectId.isEmpty() || projectId.get().isBlank();
        })) {
            // Reject the whole snapshot before touching the cache, then restore the previous subscription.
            rejectPending(addition -> subscription.additions.contains(addition) && !addition.projects.isEmpty(),
                    "SSE project requests require a non-blank projectId on every feature in the initial state", afterUnlock);
            return;
        }

        LOGGER.debug("Receiving response for missing features");
        processEvent(states);
        subscription.accepted = true;
        acceptedScope = subscription.scope;
        pendingAdditions.removeIf(addition -> {
            boolean covered = acceptedScope.features.keySet().containsAll(addition.featureIds)
                    && acceptedScope.projects.containsAll(addition.projects);
            if (covered) {
                afterUnlock.add(() -> addition.accept(states));
            }
            return covered;
        });
        if (!pendingAdditions.isEmpty()) {
            connect(pendingAdditions, afterUnlock);
        }
    }

    private void onEvaluationError(Subscription subscription, String message, List<Runnable> afterUnlock) {
        if (subscription.accepted) {
            LOGGER.warn("Izanami failed to evaluate current subscription (features {}, projects {}): {}. Cached values " +
                            "are kept and live updates continue, but changes made while disconnected may be missed",
                    subscription.scope.features.keySet(), subscription.scope.projects, message);
        } else if (subscription.additions.isEmpty()) {
            LOGGER.error("Izanami rejected a subscription that it accepted before (features {}, projects {}): {}. One of " +
                            "these ids was probably deleted or is not authorized anymore. Cached values are kept and live " +
                            "updates continue, but new features and projects can't be loaded until this id is available " +
                            "again or this client is restarted",
                    subscription.scope.features.keySet(), subscription.scope.projects, message);
        } else if (subscription.additions.size() > 1) {
            LOGGER.debug("Izanami rejected the additions of {} requests, retrying the last one alone: {}",
                    subscription.additions.size(), message);
            connect(subscription.additions.subList(subscription.additions.size() - 1, subscription.additions.size()), afterUnlock);
        } else {
            var rejected = subscription.additions.get(0);
            LOGGER.error("Izanami rejected the subscription while adding features {} and projects {}: {}",
                    rejected.featureIds, rejected.projects, message);
            rejectedAdditions.add(rejected.featureIds, rejected.projects, message);
            // Other pending additions may contain the same ids
            rejectPending(addition -> addition == rejected
                            || rejectedAdditions.findReason(addition.featureIds, addition.projects, acceptedScope).isPresent(),
                    message, afterUnlock);
        }
    }

    /**
     * Drop some pending additions, then subscribe to what remains: accepted scope and other pending additions.
     */
    private void rejectPending(Predicate<Addition> isRejected, String reason, List<Runnable> afterUnlock) {
        pendingAdditions.removeIf(addition -> {
            boolean rejected = isRejected.test(addition);
            if (rejected) {
                afterUnlock.add(() -> addition.reject(reason));
            }
            return rejected;
        });
        connect(pendingAdditions, afterUnlock);
    }

    @Override
    public CompletableFuture<Void> disconnect() {
        synchronized (lock) {
            // A late event must not open a new connection
            currentSubscription = null;
        }
        return this.sseClient.close();
    }

    private void evaluateCachedFeature(FeatureRequest request, SpecificFeatureRequest selection, Feature<?> feature,
                                       Map<String, Result> activation, Map<String, SpecificFeatureRequest> scripts) {
        var result = FeatureEvaluation.evaluate(feature, request);
        if (result.isPresent()) {
            activation.put(feature.id, result.get());
        } else {
            scripts.put(selection.feature, selection);
        }
    }

    private CompletableFuture<Map<String, Result>> fetchScripts(FeatureRequest request,
                                                               Map<String, SpecificFeatureRequest> scripts) {
        if (scripts.isEmpty()) {
            return CompletableFuture.completedFuture(Collections.emptyMap());
        }
        var scriptRequest = request.copy().clearFeatures().withSpecificFeatures(new HashSet<>(scripts.values()));
        scriptRequest.projects.clear();
        return underlying.featureValues(scriptRequest).thenApply(result -> result.results);
    }

    @Override
    public CompletableFuture<IzanamiResult> featureValues(FeatureRequest request) {
        LOGGER.debug("Feature states is requested for {}", String.join(",", request.features.keySet()));
        Set<SpecificFeatureRequest> missingFeatures = new HashSet<>();
        Set<String> missingProjects = new HashSet<>(request.projects);
        missingProjects.removeAll(scope.projects);
        Map<String, SpecificFeatureRequest> scriptFeatures = new HashMap<>();
        Set<String> selectedProjectFeatures = new HashSet<>();
        Map<String, IzanamiResult.Result> activation = new ConcurrentHashMap<>();

        cache.asMap().forEach((id, feature) -> {
            if (FeatureEvaluation.belongsToProject(feature, request.projects)) {
                selectedProjectFeatures.add(id);
                if (!request.features.containsKey(id)) {
                    evaluateCachedFeature(request, SpecificFeatureRequest.feature(id), feature, activation, scriptFeatures);
                }
            }
        });

        request.features.values().forEach(f -> {
            var maybeFeature = cache.getIfPresent(f.feature);
            if (Objects.isNull(maybeFeature)) {
                LOGGER.debug("Feature {} is absent from cache", f.feature);
                if (!scope.features.containsKey(f.feature)) {
                    LOGGER.debug("Feature {} is not in scope, adding it", f.feature);
                    missingFeatures.add(f);
                }
            } else {
                evaluateCachedFeature(request, f, maybeFeature, activation, scriptFeatures);
            }
        });

        LOGGER.debug("Activation is {}", activation);

        if (LOGGER.isDebugEnabled() && !missingFeatures.isEmpty()) {
            LOGGER.debug("Missing features in cache and current scope : {}", missingFeatures.stream().map(f -> f.feature).collect(Collectors.joining(",")));
        } else if(LOGGER.isDebugEnabled()) {
            LOGGER.debug("No missing features in cache");
        }

        List<CompletableFuture<Map<String, Result>>> results = new ArrayList<>();
        if (!missingFeatures.isEmpty() || !missingProjects.isEmpty()) {
            LOGGER.debug("Requesting {} missing features", missingFeatures.size());
            results.add(subscribeTo(request, missingFeatures, missingProjects, states -> {
                Map<String, IzanamiResult.Result> missingResults = new HashMap<>();
                if (!request.projects.isEmpty()) {
                    selectedProjectFeatures.clear();
                    scriptFeatures.clear();
                }
                states.features.forEach((key, value) -> {
                    LOGGER.debug("Received {} for feature {}", value.active, key);
                    boolean selectedByProject = FeatureEvaluation.belongsToProject(value, request.projects);
                    if (selectedByProject) {
                        selectedProjectFeatures.add(key);
                    }
                    if (request.features.containsKey(key) || selectedByProject) {
                        if (!request.projects.isEmpty()) {
                            if (FeatureEvaluation.evaluate(value, request).isEmpty()) {
                                scriptFeatures.put(key, request.features.getOrDefault(key, SpecificFeatureRequest.feature(key)));
                                return;
                            }
                        }
                        missingResults.put(key, new IzanamiResult.Success(value.active));
                    }
                });
                return missingResults;
            }));
        }

        if (request.projects.isEmpty() && !scriptFeatures.isEmpty()) {
            results.add(fetchScripts(request, scriptFeatures));
        }

        LOGGER.debug("Will wait for {} queries", results.size());
        return CompletableFuture.allOf(results.toArray(new CompletableFuture[0])).thenCompose(useless -> {
            results.forEach(cf -> {
                var act = cf.join();
                act.entrySet().stream()
                        .filter(entry -> Objects.nonNull(entry.getValue()) && Objects.nonNull(entry.getKey()))
                        .forEach(entry -> activation.put(entry.getKey(), entry.getValue()));
            });
            // Project snapshots may discover scripts on the first request. Fetch them once, after validation,
            // and merge last so neither their values nor their errors can be replaced by SSE activations.
            return request.projects.isEmpty()
                    ? CompletableFuture.<Map<String, Result>>completedFuture(Collections.emptyMap())
                    : fetchScripts(request, scriptFeatures);
        }).thenApply(scriptResults -> {
            activation.putAll(scriptResults);
            // ConcurrentHashMap does not support null values, therefore we switch to a simple HashMap
            var activationWithMaybeNulls = new HashMap<String, Result>();
            activation.forEach((id, result) -> {
                if (request.features.containsKey(id) || selectedProjectFeatures.contains(id)) {
                    activationWithMaybeNulls.put(id, result);
                }
            });
            request.features.values().stream().map(f -> f.feature).forEach(id -> {
                if (!activation.containsKey(id)) {
                    var errorStrategy = request.errorStrategyFor(id).orElseGet(() -> configuration.errorStrategy);
                    String errorMessage = FeatureEvaluation.missingFeatureMessage(id);
                    activationWithMaybeNulls.put(id, FeatureEvaluation.error(errorStrategy, errorMessage));
                } else {
                    activationWithMaybeNulls.put(id, activation.get(id));
                }
            });
            return new IzanamiResult(activationWithMaybeNulls, configuration.castStrategy, configuration.errorStrategy);
        });
    }

    @Override
    public ClientConfiguration configuration() {
        return configuration;
    }
}
