package fr.maif.requests.events;

import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class EvaluationErrorParsingTest {
    private static Optional<IzanamiEvent> parse(String data) {
        var sseMachine = new SSEClient.SSEStateMachine();
        return Stream.of("event: ERROR", "id: 2132482913739997198", "data: " + data, "")
                .map(sseMachine::addLine)
                .flatMap(Optional::stream)
                .findFirst()
                .flatMap(SSEClient.EventService::fromSSE);
    }

    @Test
    void parses_the_message_sent_by_izanami() {
        var event = parse("{\"_id\":2132482913739997198,\"timestamp\":\"2026-12-14T14:28:40.909194Z\"," +
                "\"payload\":\"One or more requested targets do not exist or are inaccessible\",\"type\":\"ERROR\"}");

        assertThat(event).containsInstanceOf(IzanamiEvent.EvaluationError.class);
        assertThat(((IzanamiEvent.EvaluationError) event.get()).message)
                .isEqualTo("One or more requested targets do not exist or are inaccessible");
    }

    @Test
    void accepts_an_error_without_message() {
        var event = parse("{\"type\":\"ERROR\"}");

        assertThat(event).containsInstanceOf(IzanamiEvent.EvaluationError.class);
        assertThat(((IzanamiEvent.EvaluationError) event.get()).message).isEmpty();
    }
}
