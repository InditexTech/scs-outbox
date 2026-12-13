package dev.inditex.scsoutbox.jdbc;

import java.sql.Array;
import java.sql.Types;
import java.util.Set;

import dev.inditex.scsoutbox.serialization.OutboxMessageSerializer;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.SqlParameterValue;
import org.springframework.jdbc.core.SqlTypeValue;

/**
 * PostgreSQL-specific compacting repository leveraging {@code DISTINCT ON}, parameterized {@code ANY (?)} destination filtering,
 * parameterized {@code LIMIT ?}, and {@code pg_stat_all_tables} estimated count.
 */
public class CompactingPostgresqlJdbcOutboxMessageRepository extends CompactingJdbcOutboxMessageRepository {

  private static final String FIND_ALL_TEMPLATE = """
      SELECT ID, BINDING_NAME, CAPTURED_AT, DESTINATION, HEADERS, PAYLOAD, COMPACTION_KEY, COMPACTION_SEQ
      FROM (
        (
          SELECT DISTINCT ON (DESTINATION, COMPACTION_KEY)
            ID, BINDING_NAME, CAPTURED_AT, DESTINATION, HEADERS, PAYLOAD, COMPACTION_KEY, COMPACTION_SEQ
          FROM %1$s
          WHERE COMPACTION_KEY IS NOT NULL
            AND NOT (DESTINATION = ANY (?))
          ORDER BY DESTINATION, COMPACTION_KEY, COMPACTION_SEQ DESC
        )
        UNION ALL
        (
          SELECT ID, BINDING_NAME, CAPTURED_AT, DESTINATION, HEADERS, PAYLOAD, COMPACTION_KEY, COMPACTION_SEQ
          FROM %1$s
          WHERE COMPACTION_KEY IS NULL
            AND NOT (DESTINATION = ANY (?))
        )
      ) pending
      ORDER BY CAPTURED_AT ASC, COMPACTION_SEQ ASC
      LIMIT ?""";

  private final String findAllSql;

  /**
   * Creates a new PostgreSQL compacting repository for the given table.
   *
   * @param jdbcTemplate the JDBC template to use
   * @param table the validated outbox table location
   * @param outboxMessageSerializer serializer used for headers and payloads
   */
  @SuppressWarnings("java:S2077") // False positive: schema/table names are validated by DbNamingValidator.
  public CompactingPostgresqlJdbcOutboxMessageRepository(
      final JdbcTemplate jdbcTemplate,
      final Table table,
      final OutboxMessageSerializer outboxMessageSerializer) {
    super(jdbcTemplate, table, outboxMessageSerializer);
    this.findAllSql = FIND_ALL_TEMPLATE.formatted(table.getQualifiedTableName());
  }

  @Override
  protected Query buildFindAllQuery(final Set<String> excludedDestinations, final int maxResults) {
    final SqlTypeValue excludedArray = textArrayParam(excludedDestinations);
    final SqlParameterValue limit = new SqlParameterValue(Types.INTEGER, maxResults > 0 ? maxResults : null);
    return Query.of(this.findAllSql, excludedArray, excludedArray, limit);
  }

  private static SqlTypeValue textArrayParam(final Set<String> excludedDestinations) {
    final String[] values = excludedDestinations == null || excludedDestinations.isEmpty()
        ? new String[0]
        : excludedDestinations.toArray(String[]::new);
    return (ps, paramIndex, sqlType, typeName) -> {
      final Array array = ps.getConnection().createArrayOf("text", values);
      ps.setArray(paramIndex, array);
    };
  }

  @Override
  protected Query getEstimatedCountQuery() {
    final String sql = "SELECT n_live_tup FROM pg_stat_all_tables WHERE relname = LOWER(?) AND schemaname = LOWER(?)";
    return Query.of(sql, this.getTableName(), this.getSchema());
  }
}
