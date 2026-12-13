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

  /**
   * Creates a dialect-appropriate {@link CompactingJdbcOutboxMessageRepository}.
   *
   * @param jdbcTemplate the JDBC template to use
   * @param datasourceMetadata the detected database metadata
   * @param table the validated outbox table location
   * @param outboxMessageSerializer serializer used for headers and payloads
   * @return a compacting JDBC repository instance
   */
  public static CompactingJdbcOutboxMessageRepository create(
      final JdbcTemplate jdbcTemplate,
      final DataSourceMetadata datasourceMetadata,
      final Table table,
      final OutboxMessageSerializer outboxMessageSerializer) {

    return switch (datasourceMetadata.getDatabaseType()) {
      case POSTGRESQL -> new CompactingPostgresqlJdbcOutboxMessageRepository(
          jdbcTemplate, table, outboxMessageSerializer);
      case MARIADB -> new CompactingMariadbJdbcOutboxMessageRepository(
          jdbcTemplate, table, outboxMessageSerializer);
      default -> {
        log.warn("Database type {} not specifically handled for compaction, using default compacting JDBC repository implementation.",
            datasourceMetadata.getDatabaseType());
        yield new CompactingJdbcOutboxMessageRepository(
            jdbcTemplate, table, outboxMessageSerializer);
      }
    };
  }
}
