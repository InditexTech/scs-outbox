package dev.inditex.scsoutbox.jdbc;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import javax.sql.DataSource;

import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.InitializingBean;

/**
 * Fail-fast startup validator verifying that the configured JDBC outbox table contains the {@code COMPACTION_KEY} and
 * {@code COMPACTION_SEQ} columns required when outbox compaction is enabled.
 */
@RequiredArgsConstructor
public class JdbcCompactionSchemaValidator implements InitializingBean {

  private final DataSource dataSource;

  private final Table table;

  @Override
  public void afterPropertiesSet() {
    this.validate();
  }

  /**
   * Verifies that the configured outbox table defines both {@code COMPACTION_KEY} and {@code COMPACTION_SEQ}.
   *
   * @throws IllegalStateException if either required column is missing or schema metadata cannot be read
   */
  public void validate() {
    final Set<String> columns = this.discoverColumns();
    final List<String> missingColumns = new ArrayList<>();
    if (!columns.contains(CompactingJdbcOutboxMessageRepository.COMPACTION_KEY_COLUMN)) {
      missingColumns.add(CompactingJdbcOutboxMessageRepository.COMPACTION_KEY_COLUMN);
    }
    if (!columns.contains(CompactingJdbcOutboxMessageRepository.COMPACTION_SEQ_COLUMN)) {
      missingColumns.add(CompactingJdbcOutboxMessageRepository.COMPACTION_SEQ_COLUMN);
    }
    if (!missingColumns.isEmpty()) {
      throw new IllegalStateException(
          "Outbox compaction is enabled, but table ["
              + this.table.getQualifiedTableName()
              + "] is missing required column(s): " + missingColumns + ". "
              + "Add COMPACTION_KEY (varchar) and COMPACTION_SEQ (identity/auto_increment bigint) columns to the outbox table, "
              + "or disable compaction with scs-outbox.publishing.compaction.enabled=false.");
    }
  }

  private Set<String> discoverColumns() {
    try (Connection connection = this.dataSource.getConnection()) {
      final DatabaseMetaData metaData = connection.getMetaData();
      final String catalog = connection.getCatalog();
      final String schema = this.table.schemaName().value();
      final String tableName = this.table.tableName().value();

      for (final LookupTarget target : buildLookupTargets(catalog, schema, tableName)) {
        final Set<String> columns = readColumnNames(metaData, target.catalog(), target.schema(), target.tableName());
        if (!columns.isEmpty()) {
          return columns;
        }
      }
      return Set.of();
    } catch (final SQLException e) {
      throw new IllegalStateException(
          "Failed to inspect schema for outbox compaction on table [" + this.table.getQualifiedTableName() + "].", e);
    }
  }

  private static List<LookupTarget> buildLookupTargets(final String catalog, final String schema, final String tableName) {
    final String lowerSchema = schema.toLowerCase(Locale.ROOT);
    final String upperSchema = schema.toUpperCase(Locale.ROOT);
    final String lowerTable = tableName.toLowerCase(Locale.ROOT);
    final String upperTable = tableName.toUpperCase(Locale.ROOT);

    return List.of(
        new LookupTarget(catalog, schema, tableName),
        new LookupTarget(catalog, lowerSchema, lowerTable),
        new LookupTarget(catalog, upperSchema, upperTable),
        // MariaDB maps schema names to catalog in DatabaseMetaData
        new LookupTarget(schema, null, tableName),
        new LookupTarget(schema, null, lowerTable),
        new LookupTarget(schema, null, upperTable));
  }

  private static Set<String> readColumnNames(
      final DatabaseMetaData metaData,
      final String catalog,
      final String schemaPattern,
      final String tableNamePattern) throws SQLException {
    final Set<String> columns = new HashSet<>();
    try (ResultSet rs = metaData.getColumns(catalog, schemaPattern, tableNamePattern, null)) {
      while (rs.next()) {
        final String columnName = rs.getString("COLUMN_NAME");
        if (columnName != null) {
          columns.add(columnName.toUpperCase(Locale.ROOT));
        }
      }
    }
    return columns;
  }

  private record LookupTarget(String catalog, String schema, String tableName) {
  }
}
