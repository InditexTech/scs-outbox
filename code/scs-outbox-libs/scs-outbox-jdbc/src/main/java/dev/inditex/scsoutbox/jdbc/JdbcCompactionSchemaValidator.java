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
      final String schema = this.table.schemaName().value().isBlank() ? null : this.table.schemaName().value();
      final String tableName = this.table.tableName().value();

      Set<String> columns = readColumnNames(metaData, catalog, schema, tableName);
      if (columns.isEmpty()) {
        columns = readColumnNames(metaData, catalog,
            schema != null ? schema.toLowerCase(Locale.ROOT) : null,
            tableName.toLowerCase(Locale.ROOT));
      }
      if (columns.isEmpty()) {
        columns = readColumnNames(metaData, catalog,
            schema != null ? schema.toUpperCase(Locale.ROOT) : null,
            tableName.toUpperCase(Locale.ROOT));
      }
      if (columns.isEmpty() && schema != null) {
        // MariaDB maps schema to catalog in DatabaseMetaData
        columns = readColumnNames(metaData, schema, null, tableName);
        if (columns.isEmpty()) {
          columns = readColumnNames(metaData, schema, null, tableName.toLowerCase(Locale.ROOT));
        }
        if (columns.isEmpty()) {
          columns = readColumnNames(metaData, schema, null, tableName.toUpperCase(Locale.ROOT));
        }
      }
      return columns;
    } catch (final SQLException e) {
      throw new IllegalStateException(
          "Failed to inspect schema for outbox compaction on table [" + this.table.getQualifiedTableName() + "].", e);
    }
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
}
