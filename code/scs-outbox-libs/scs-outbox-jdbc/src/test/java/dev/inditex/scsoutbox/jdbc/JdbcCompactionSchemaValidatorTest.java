package dev.inditex.scsoutbox.jdbc;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import javax.sql.DataSource;

import org.junit.jupiter.api.Test;

class JdbcCompactionSchemaValidatorTest {

  private final Table table = new Table(new SchemaName("public"), new TableName("scs_outbox"));

  @Test
  void succeeds_when_both_compaction_columns_exist() throws Exception {
    final DataSource dataSource = mockDataSourceWithColumns(List.of("id", "compaction_key", "compaction_seq"));
    final JdbcCompactionSchemaValidator validator = new JdbcCompactionSchemaValidator(dataSource, this.table);

    assertThatCode(validator::afterPropertiesSet).doesNotThrowAnyException();
  }

  @Test
  void fails_fast_when_both_compaction_columns_are_missing() throws Exception {
    final DataSource dataSource = mockDataSourceWithColumns(List.of("ID", "DESTINATION", "PAYLOAD"));
    final JdbcCompactionSchemaValidator validator = new JdbcCompactionSchemaValidator(dataSource, this.table);

    assertThatThrownBy(validator::afterPropertiesSet)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("public.scs_outbox")
        .hasMessageContaining("COMPACTION_KEY")
        .hasMessageContaining("COMPACTION_SEQ");
  }

  @Test
  void fails_fast_when_only_compaction_seq_is_missing() throws Exception {
    final DataSource dataSource = mockDataSourceWithColumns(List.of("ID", "COMPACTION_KEY"));
    final JdbcCompactionSchemaValidator validator = new JdbcCompactionSchemaValidator(dataSource, this.table);

    assertThatThrownBy(validator::afterPropertiesSet)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("COMPACTION_SEQ")
        .hasMessageNotContaining("[COMPACTION_KEY");
  }

  @Test
  void fails_fast_when_only_compaction_key_is_missing() throws Exception {
    final DataSource dataSource = mockDataSourceWithColumns(List.of("ID", "COMPACTION_SEQ"));
    final JdbcCompactionSchemaValidator validator = new JdbcCompactionSchemaValidator(dataSource, this.table);

    assertThatThrownBy(validator::afterPropertiesSet)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("COMPACTION_KEY")
        .hasMessageNotContaining("COMPACTION_SEQ]");
  }

  @Test
  void succeeds_via_catalog_fallback_when_initial_schema_lookups_return_empty() throws Exception {
    final DataSource dataSource = mock(DataSource.class);
    final Connection connection = mock(Connection.class);
    final DatabaseMetaData metaData = mock(DatabaseMetaData.class);
    final ResultSet emptyRs = mock(ResultSet.class);
    final ResultSet matchingRs = mockResultSet(List.of("COMPACTION_KEY", "COMPACTION_SEQ"));

    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.getCatalog()).thenReturn("default_cat");
    when(connection.getMetaData()).thenReturn(metaData);
    when(emptyRs.next()).thenReturn(false);
    when(metaData.getColumns(any(), any(), any(), any())).thenReturn(emptyRs);
    when(metaData.getColumns("my_schema", null, "scs_outbox", null)).thenReturn(matchingRs);

    final Table schemaTable = new Table(new SchemaName("my_schema"), new TableName("scs_outbox"));
    final JdbcCompactionSchemaValidator validator = new JdbcCompactionSchemaValidator(dataSource, schemaTable);

    assertThatCode(validator::afterPropertiesSet).doesNotThrowAnyException();
  }

  @Test
  void fails_fast_when_table_not_found_across_all_lookups() throws Exception {
    final DataSource dataSource = mockDataSourceWithColumns(List.of());
    final JdbcCompactionSchemaValidator validator = new JdbcCompactionSchemaValidator(dataSource, this.table);

    assertThatThrownBy(validator::afterPropertiesSet)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("COMPACTION_KEY")
        .hasMessageContaining("COMPACTION_SEQ");
  }

  @Test
  void fails_fast_on_sql_exception() throws Exception {
    final DataSource dataSource = mock(DataSource.class);
    when(dataSource.getConnection()).thenThrow(new SQLException("connection refused"));
    final JdbcCompactionSchemaValidator validator = new JdbcCompactionSchemaValidator(dataSource, this.table);

    assertThatThrownBy(validator::afterPropertiesSet)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Failed to inspect schema")
        .hasCauseInstanceOf(SQLException.class);
  }

  private static DataSource mockDataSourceWithColumns(final List<String> columnNames) throws SQLException {
    final DataSource dataSource = mock(DataSource.class);
    final Connection connection = mock(Connection.class);
    final DatabaseMetaData metaData = mock(DatabaseMetaData.class);
    final ResultSet rs = mockResultSet(columnNames);

    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.getCatalog()).thenReturn("postgres");
    when(connection.getMetaData()).thenReturn(metaData);
    when(metaData.getColumns(any(), any(), any(), any())).thenReturn(rs);
    return dataSource;
  }

  private static ResultSet mockResultSet(final List<String> columnNames) throws SQLException {
    final ResultSet rs = mock(ResultSet.class);
    final int[] index = {-1};
    when(rs.next()).thenAnswer(inv -> {
      index[0]++;
      return index[0] < columnNames.size();
    });
    when(rs.getString("COLUMN_NAME")).thenAnswer(inv -> columnNames.get(index[0]));
    return rs;
  }
}
