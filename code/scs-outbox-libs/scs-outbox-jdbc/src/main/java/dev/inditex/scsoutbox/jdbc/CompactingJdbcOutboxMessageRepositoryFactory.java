package dev.inditex.scsoutbox.jdbc;

import dev.inditex.scsoutbox.serialization.OutboxMessageSerializer;

import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Factory for creating {@link CompactingJdbcOutboxMessageRepository} instances based on the detected database type.
 */
@Slf4j
public final class CompactingJdbcOutboxMessageRepositoryFactory {

  private CompactingJdbcOutboxMessageRepositoryFactory() {
    // Prevent instantiation
  }

  public static CompactingJdbcOutboxMessageRepository create(
      final JdbcTemplate jdbcTemplate,
      final DataSourceMetadata datasourceMetadata,
      final Table table,
      final OutboxMessageSerializer outboxMessageSerializer) {

    switch (datasourceMetadata.getDatabaseType()) {
      case POSTGRESQL:
        return new CompactingPostgresqlJdbcOutboxMessageRepository(
            jdbcTemplate, table, outboxMessageSerializer);
      case MARIADB:
        return new CompactingMariadbJdbcOutboxMessageRepository(
            jdbcTemplate, table, outboxMessageSerializer);
      default:
        log.warn("Database type {} not specifically handled for compaction, using default compacting JDBC repository implementation.",
            datasourceMetadata.getDatabaseType());
        return new CompactingJdbcOutboxMessageRepository(
            jdbcTemplate, table, outboxMessageSerializer);
    }
  }
}
