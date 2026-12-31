package walberg;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Turns one Debezium JSON event into a ChangeEvent.
 *
 * The caller must skip tombstones (null values) before calling parse().
 * A malformed event throws IllegalArgumentException. It is never skipped silently.
 */
public class EventParser {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static ChangeEvent parse(String json) {
        JsonNode root;
        try {
            root = MAPPER.readTree(json);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Event is not valid JSON: " + e.getOriginalMessage(), e);
        }

        String op = requireText(root, "op");
        JsonNode source = requireObject(root, "source");
        String table = requireText(source, "table");
        long lsn = requireLong(source, "lsn");

        JsonNode before = optionalObject(root, "before");
        JsonNode after = optionalObject(root, "after");

        // Check that the rows match the operation.
        switch (op) {
            case "r", "c" -> require(after != null, "op=" + op + " needs an 'after' row");
            case "u" -> require(before != null && after != null, "op=u needs both 'before' and 'after'");
            case "d" -> require(before != null, "op=d needs a 'before' row");
            default -> throw new IllegalArgumentException("Unknown op: " + op);
        }

        return new ChangeEvent(table, op, before, after, lsn);
    }

    // A field that must be present and must be text.
    private static String requireText(JsonNode node, String name) {
        JsonNode value = node.get(name);
        if (value == null || !value.isTextual()) {
            throw new IllegalArgumentException("Missing or non-text field: " + name);
        }
        return value.asText();
    }

    // A field that must be present and must be a number.
    private static long requireLong(JsonNode node, String name) {
        JsonNode value = node.get(name);
        if (value == null || !value.isIntegralNumber()) {
            throw new IllegalArgumentException("Missing or non-integer field: " + name);
        }
        return value.asLong();
    }

    // A field that must be present and must be an object (for example source).
    private static JsonNode requireObject(JsonNode node, String name) {
        JsonNode value = node.get(name);
        if (value == null || !value.isObject()) {
            throw new IllegalArgumentException("Missing or non-object field: " + name);
        }
        return value;
    }

    // A field that may be absent or JSON null. Returns Java null in both cases.
    private static JsonNode optionalObject(JsonNode node, String name) {
        JsonNode value = node.get(name);
        if (value == null || value.isNull()) {
            return null;
        }
        if (!value.isObject()) {
            throw new IllegalArgumentException("Field is not an object: " + name);
        }
        return value;
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalArgumentException(message);
        }
    }
}
