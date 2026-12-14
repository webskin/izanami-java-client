package fr.maif.requests;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import fr.maif.http.ResponseUtils;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;

import static fr.maif.Mocks.feature;
import static fr.maif.Mocks.overload;

/**
 * Izanami stub that behaves as the real one for SSE: it keeps streams open, and answers HTTP 200 followed by an ERROR
 * event when one of the requested ids is unknown. Updates of valid ids are still sent after this ERROR.
 */
class StreamingIzanami implements AutoCloseable {
    static final String MESSAGE = "One or more requested targets do not exist or are inaccessible";

    private final HttpServer server;
    private final ExecutorService executor = Executors.newCachedThreadPool();
    /** Project by feature */
    private final Map<String, String> projectByFeature = new TreeMap<>();
    private final Map<String, Boolean> activations = new HashMap<>();
    private final Set<String> projects = new HashSet<>();
    private final List<Stream> streams = new ArrayList<>();
    private final List<String> subscriptions = new CopyOnWriteArrayList<>();
    private final List<String> methods = new CopyOnWriteArrayList<>();
    /** Evaluations wait for this latch */
    private volatile CountDownLatch evaluation = new CountDownLatch(0);

    private static final class Stream {
        private final HttpExchange exchange;
        private final Set<String> features;
        private final Set<String> projects;

        private Stream(HttpExchange exchange, Set<String> features, Set<String> projects) {
            this.exchange = exchange;
            this.features = features;
            this.projects = projects;
        }

        private void send(String type, ObjectNode event) {
            event.put("_id", 2132482913739997198L).put("type", type);
            try {
                exchange.getResponseBody().write(("event: " + type + "\nid: 2132482913739997198\ndata: " + event + "\n\n")
                        .getBytes(StandardCharsets.UTF_8));
                exchange.getResponseBody().flush();
            } catch (IOException e) {
                // Client left
            }
        }
    }

    StreamingIzanami() throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.setExecutor(executor);
        server.createContext("/api/v2/events", this::subscribe);
        server.createContext("/api/v2/_events", this::subscribe);
        server.start();
    }

    String url() {
        return "http://localhost:" + server.getAddress().getPort() + "/api";
    }

    synchronized StreamingIzanami withFeature(String id, String project, boolean active) {
        projects.add(project);
        projectByFeature.put(id, project);
        activations.put(id, active);
        return this;
    }

    /** Subscriptions received so far, for instance "f1,f2|project" */
    List<String> subscriptions() {
        return subscriptions;
    }

    String lastSubscription() {
        return subscriptions.get(subscriptions.size() - 1);
    }

    List<String> methods() {
        return methods;
    }

    void holdEvaluations() {
        evaluation = new CountDownLatch(1);
    }

    void releaseEvaluations() {
        evaluation.countDown();
    }

    synchronized void update(String id, boolean active) {
        activations.put(id, active);
        var event = ResponseUtils.mapper.createObjectNode().put("id", id);
        event.set("payload", json(id));
        sendTo(id, "FEATURE_UPDATED", event);
    }

    synchronized void delete(String id) {
        var event = ResponseUtils.mapper.createObjectNode().put("payload", id);
        sendTo(id, "FEATURE_DELETED", event);
        projectByFeature.remove(id);
    }

    /** What happens at each refresh interval */
    synchronized void refresh() {
        streams.forEach(this::evaluate);
    }

    synchronized void disconnectClients() {
        streams.forEach(stream -> stream.exchange.close());
        streams.clear();
    }

    synchronized void deleteProjectSilently(String project) {
        projects.remove(project);
        projectByFeature.values().removeIf(project::equals);
    }

    private void sendTo(String id, String type, ObjectNode event) {
        streams.stream()
                .filter(s -> s.features.contains(id) || s.projects.contains(projectByFeature.get(id)))
                .forEach(s -> s.send(type, event));
    }

    private ObjectNode json(String id) {
        boolean active = activations.get(id);
        ObjectNode node = ResponseUtils.mapper.valueToTree(feature(id, active).withOverload(overload(active)));
        return node.put("projectId", projectByFeature.get(id));
    }

    private void evaluate(Stream stream) {
        var event = ResponseUtils.mapper.createObjectNode();
        if (projectByFeature.keySet().containsAll(stream.features) && projects.containsAll(stream.projects)) {
            var payload = event.putObject("payload");
            projectByFeature.forEach((id, project) -> {
                if (stream.features.contains(id) || stream.projects.contains(project)) {
                    payload.set(id, json(id));
                }
            });
            stream.send("FEATURE_STATES", event);
        } else {
            event.put("timestamp", "2026-12-14T14:28:40.909194Z").put("payload", MESSAGE);
            stream.send("ERROR", event);
        }
    }

    private void subscribe(HttpExchange exchange) throws IOException {
        Set<String> features = new TreeSet<>();
        Set<String> requestedProjects = new TreeSet<>();
        if (exchange.getRequestURI().getPath().endsWith("/_events")) {
            var request = ResponseUtils.mapper.readTree(exchange.getRequestBody()).path("request");
            request.path("features").forEach(node -> features.add(node.asText()));
            request.path("projects").forEach(node -> requestedProjects.add(node.asText()));
        } else {
            for (String parameter : exchange.getRequestURI().getRawQuery().split("&")) {
                var nameAndValue = parameter.split("=", 2);
                var ids = List.of(URLDecoder.decode(nameAndValue[1], StandardCharsets.UTF_8).split(","));
                if (nameAndValue[0].equals("features")) {
                    features.addAll(ids);
                } else if (nameAndValue[0].equals("projects")) {
                    requestedProjects.addAll(ids);
                }
            }
        }
        var latch = evaluation;
        methods.add(exchange.getRequestMethod());
        subscriptions.add(String.join(",", features) + "|" + String.join(",", requestedProjects));
        exchange.getResponseHeaders().add("Content-Type", "text/event-stream");
        exchange.sendResponseHeaders(200, 0);
        try {
            latch.await();
        } catch (InterruptedException e) {
            return;
        }
        synchronized (this) {
            var stream = new Stream(exchange, features, requestedProjects);
            evaluate(stream);
            streams.add(stream);
        }
    }

    @Override
    public void close() {
        releaseEvaluations();
        server.stop(0);
        executor.shutdownNow();
    }
}
