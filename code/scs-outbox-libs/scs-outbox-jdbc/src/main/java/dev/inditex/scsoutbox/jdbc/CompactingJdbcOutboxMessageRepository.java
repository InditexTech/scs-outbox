package dev.inditex.scsoutbox.jdbc;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;

import dev.inditex.scsoutbox.OutboxMessage;
import dev.inditex.scsoutbox.serialization.OutboxMessageSerializer;
import dev.inditex.scsoutbox.serialization.OutboxMessageSerializer.SerializedOutboxMessage;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * JDBC implementation of {@link dev.inditex.scsoutbox.OutboxMessageRepository} with database-native compaction support.
 *
 * <p>Requires the opt-in {@code COMPACTION_KEY} and {@code COMPACTION_SEQ} columns on the configured outbox table. Compaction is evaluated
 * across the entire pending table using a SQL window function so {@code maxResults} bounds only the number of surviving messages published
 * per cycle.
 */
public class CompactingJdbcOutboxMessageRepository extends JdbcOutboxMessageRepository {

  /** Column name storing the optional compaction key. */
  public static final String COMPACTION_KEY_COLUMN = "COMPACTION_KEY";

  /** Column name storing the database-generated monotonic compaction sequence. */
  public static final String COMPACTION_SEQ_COLUMN = "COMPACTION_SEQ";

  private static final String FIND_ALL_TEMPLATE = """
      WITH compacted AS (
        SELECT ID, BINDING_NAME, CAPTURED_AT, DESTINATION, HEADERS, PAYLOAD, COMPACTION_KEY, COMPACTION_SEQ,
               ROW_NUMBER() OVER (PARTITION BY DESTINATION, COMPACTION_KEY ORDER BY COMPACTION_SEQ DESC) AS rn
        FROM %1$s
        WHERE COMPACTION_KEY IS NOT NULL%2$s
      )
      SELECT ID, BINDING_NAME, CAPTURED_AT, DESTINATION, HEADERS, PAYLOAD, COMPACTION_KEY, COMPACTION_SEQ
      FROM (
        SELECT ID, BINDING_NAME, CAPTURED_AT, DESTINATION, HEADERS, PAYLOAD, COMPACTION_KEY, COMPACTION_SEQ
        FROM compacted
        WHERE rn = 1
        UNION ALL
        SELECT ID, BINDING_NAME, CAPTURED_AT, DESTINATION, HEADERS, PAYLOAD, COMPACTION_KEY, COMPACTION_SEQ
        FROM %1$s
        WHERE COMPACTION_KEY IS NULL%2$s
      ) pending
      ORDER BY CAPTURED_AT ASC, COMPACTION_SEQ ASC%3$s""";

  private final String insertSql;

  private final String deleteCompactedSql;

  /**
   * Creates a new compacting JDBC repository for the given table.
   *
   * @param jdbcTemplate the JDBC template to use
   * @param table the validated outbox table location
   * @param outboxMessageSerializer serializer used for headers and payloads
   */
  @SuppressWarnings("java:S2077") // False positive: schema/table names are validated by DbNamingValidator.
  public CompactingJdbcOutboxMessageRepository(
      final JdbcTemplate jdbcTemplate,
      final Table table,
      final OutboxMessageSerializer outboxMessageSerializer) {
    super(jdbcTemplate, table, outboxMessageSerializer);
    final String tableName = table.getQualifiedTableName();
    this.insertSql = """
        INSERT INTO %s (ID, BINDING_NAME, CAPTURED_AT, DESTINATION, HEADERS, PAYLOAD, COMPACTION_KEY)
        VALUES (?, ?, ?, ?, ?, ?, ?)""".formatted(tableName);
    this.deleteCompactedSql = """
        DELETE FROM %s
        WHERE ID = ? OR (DESTINATION = ? AND COMPACTION_KEY = ? AND COMPACTION_SEQ <= ?)""".formatted(tableName);
  }

  @Override
  @SuppressWarnings("java:S2077") // False positive: schema/table names are validated by DbNamingValidator.
  protected Query buildFindAllQuery(final Set<String> excludedDestinations, final int maxResults) {
    final List<Object> params = new ArrayList<>();
    final String exclusionClause;
    if (excludedDestinations != null && !excludedDestinations.isEmpty()) {
      final List<String> excluded = List.copyOf(excludedDestinations);
      final String placeholders = String.join(", ", Collections.nCopies(excluded.size(), "?"));
      exclusionClause = " AND DESTINATION NOT IN (" + placeholders + ")";
      params.addAll(excluded);
      params.addAll(excluded);
    } else {
      exclusionClause = "";
    }

    final String limitClause;
    if (maxResults > 0) {
      limitClause = " LIMIT ?";
      params.add(maxResults);
    } else {
      limitClause = "";
    }

    final String sql = FIND_ALL_TEMPLATE.formatted(
        this.getTable().getQualifiedTableName(),
        exclusionClause,
        limitClause);
    return Query.of(sql, params.toArray());
  }

  @Override
  protected OutboxMessage mapRow(final ResultSet rs) throws SQLException {
    final OutboxMessage base = super.mapRow(rs);
    final String compactionKey = rs.getObject(COMPACTION_KEY_COLUMN, String.class);
    final long seqValue = rs.getLong(COMPACTION_SEQ_COLUMN);
    final Long compactionSeq = rs.wasNull() ? null : seqValue;
    return base.toBuilder()
        .compactionKey(compactionKey)
        .compactionToken(compactionSeq)
        .build();
  }

  @Override
  @Transactional(propagation = Propagation.REQUIRED)
  public void save(final OutboxMessage outboxMessage) {
    final SerializedOutboxMessage serializedOutboxMessage = this.getSerializer().serialize(outboxMessage);
    this.getJdbcTemplate().update(
        this.insertSql,
        serializedOutboxMessage.getId().toString(),
        serializedOutboxMessage.getBindingName(),
        Timestamp.from(serializedOutboxMessage.getCapturedAt()),
        serializedOutboxMessage.getDestination(),
        serializedOutboxMessage.getHeaders(),
        serializedOutboxMessage.getPayload(),
        outboxMessage.getCompactionKey());
  }

  @Override
  @Transactional(propagation = Propagation.REQUIRED)
  public void delete(final OutboxMessage outboxMessage) {
    if (outboxMessage.getCompactionKey() != null && outboxMessage.getCompactionToken() instanceof Long compactionSeq) {
      this.getJdbcTemplate().update(
          this.deleteCompactedSql,
          outboxMessage.getId().toString(),
          outboxMessage.getDestination(),
          outboxMessage.getCompactionKey(),
          compactionSeq);
    } else {
      super.delete(outboxMessage);
    }
  }
}
