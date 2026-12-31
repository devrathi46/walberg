package walberg;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;

class EventParserTest {

    // Gradle runs tests from the consumer/ folder, so samples/ is one level up.
    private static String sample(String name) throws IOException {
        return Files.readString(Path.of("..", "samples", name));
    }

    @Test
    void parsesInsertSample() throws IOException {
        ChangeEvent event = EventParser.parse(sample("insert.json"));

        assertEquals("customers", event.table());
        assertEquals("c", event.op());
        assertNull(event.before());
        assertEquals(6, event.after().get("id").asInt());
        assertEquals("Fin Hart", event.after().get("name").asText());
        assertTrue(event.lsn() > 0);
    }

    @Test
    void parsesUpdateSample() throws IOException {
        ChangeEvent event = EventParser.parse(sample("update.json"));

        assertEquals("customers", event.table());
        assertEquals("u", event.op());
        assertEquals("Fin Hart", event.before().get("name").asText());
        assertEquals("Fin Hartley", event.after().get("name").asText());
    }

    @Test
    void parsesDeleteSample() throws IOException {
        ChangeEvent event = EventParser.parse(sample("delete.json"));

        assertEquals("customers", event.table());
        assertEquals("d", event.op());
        assertEquals("Fin Hartley", event.before().get("name").asText());
        assertNull(event.after());
    }

    @Test
    void rejectsMalformedJson() {
        assertThrows(IllegalArgumentException.class, () -> EventParser.parse("{not json"));
    }

    @Test
    void rejectsMissingSource() {
        String json = "{\"op\":\"c\",\"after\":{\"id\":1}}";
        assertThrows(IllegalArgumentException.class, () -> EventParser.parse(json));
    }

    @Test
    void rejectsUnknownOp() {
        String json = "{\"op\":\"x\",\"after\":{\"id\":1},\"source\":{\"table\":\"customers\",\"lsn\":1}}";
        assertThrows(IllegalArgumentException.class, () -> EventParser.parse(json));
    }
}
