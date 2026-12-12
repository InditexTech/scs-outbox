package dev.inditex.scsoutbox.jdbc;

import dev.inditex.scsoutbox.serialization.OutboxMessageSerializer;

import org.springframework.jdbc.core.JdbcTemplate;

/**
 * MariaDB/MySQL-specific compacting repository using standard window-function compaction and {@code information_schema.tables} estimated
 * count.
 */
public class CompactingMariadbJdbcOutboxMessageRepository extends CompactingJdbcOutboxMessageRepository {

  public CompactingMariadbJdbcOutboxMessageRepository(
      final JdbcTemplate jdbcTemplate,
      final Table table,
      final OutboxMessageSerializer outboxMessageSerializer) {
    super(jdbcTemplate, table, outboxMessageSerializer);
  }

  @Override
  protected Query getEstimatedCountQuery() {
    final String sql = "SELECT table_rows FROM information_schema.tables WHERE table_name = ? AND table_schema = ?";
    return Query.of(sql, this.getTableName(), this.getSchema());
  }
}
