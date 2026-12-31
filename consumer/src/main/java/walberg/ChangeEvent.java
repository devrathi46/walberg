package walberg;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * One change from Debezium, after parsing.
 *
 * @param table  the table name, for example "customers"
 * @param op     "r" (snapshot read), "c" (insert), "u" (update) or "d" (delete)
 * @param before the old row, or null when there is none
 * @param after  the new row, or null when there is none
 * @param lsn    the WAL position from source.lsn
 */
public record ChangeEvent(String table, String op, JsonNode before, JsonNode after, long lsn) {
}
