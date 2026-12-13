package dev.inditex.scsoutbox.jdbc.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import javax.sql.DataSource;

import dev.inditex.scsoutbox.jdbc.CompactingJdbcOutboxMessageRepository;
import dev.inditex.scsoutbox.jdbc.CompactingMariadbJdbcOutboxMessageRepository;
import dev.inditex.scsoutbox.jdbc.CompactingPostgresqlJdbcOutboxMessageRepository;
import dev.inditex.scsoutbox.jdbc.DataSourceMetadata;
import dev.inditex.scsoutbox.jdbc.DataSourceMetadata.JdbcDatabaseType;
import dev.inditex.scsoutbox.jdbc.JdbcCompactionSchemaValidator;
import dev.inditex.scsoutbox.jdbc.OutboxDataSourceProvider;
import dev.inditex.scsoutbox.jdbc.PostgresqlJdbcOutboxMessageRepository;
import dev.inditex.scsoutbox.serialization.OutboxMessageSerializer;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

class JdbcCompactionAutoConfigurationTest {

  private final ApplicationContextRunner baseContextRunner = new ApplicationContextRunner()
      .withConfiguration(AutoConfigurations.of(
          JdbcCompactionAutoConfiguration.class,
          JdbcOutboxAutoConfiguration.class));

  private ApplicationContextRunner contextRunnerWith(final JdbcDatabaseType dbType, final List<String> columns)
      throws SQLException {
    final DataSource primaryDataSource = mockDataSourceWithColumns(columns);
    final DataSource publishingDataSource = mockDataSourceWithColumns(columns);
    final DataSourceMetadata metadata = mock(DataSourceMetadata.class);
    when(metadata.getDatabaseType()).thenReturn(dbType);
    when(metadata.getDefaultSchema()).thenReturn("public");

    final OutboxDataSourceProvider provider = mock(OutboxDataSourceProvider.class);
    when(provider.getPrimary()).thenReturn(primaryDataSource);
    when(provider.getDedicatedForPublishing()).thenReturn(publishingDataSource);
    when(provider.getPrimaryDataSourceMetadata()).thenReturn(metadata);
    when(provider.getDedicatedForPublishingDataSourceMetadata()).thenReturn(metadata);

    return this.baseContextRunner
        .withBean(OutboxDataSourceProvider.class, () -> provider)
        .withBean(OutboxMessageSerializer.class, () -> mock(OutboxMessageSerializer.class));
  }

  @Nested
  class Disabled {

    @Test
    void creates_standard_repositories_and_no_compaction_beans_when_property_missing() throws SQLException {
      JdbcCompactionAutoConfigurationTest.this.contextRunnerWith(JdbcDatabaseType.POSTGRESQL, List.of("ID"))
          .run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).doesNotHaveBean(JdbcCompactionSchemaValidator.class);
            assertThat(context.getBean("outboxMessageRepository"))
                .isExactlyInstanceOf(PostgresqlJdbcOutboxMessageRepository.class)
                .isNotInstanceOf(CompactingJdbcOutboxMessageRepository.class);
            assertThat(context.getBean("publishingOutboxMessageRepository"))
                .isExactlyInstanceOf(PostgresqlJdbcOutboxMessageRepository.class)
                .isNotInstanceOf(CompactingJdbcOutboxMessageRepository.class);
          });
    }

    @Test
    void creates_standard_repositories_and_no_compaction_beans_when_disabled() throws SQLException {
      JdbcCompactionAutoConfigurationTest.this.contextRunnerWith(JdbcDatabaseType.POSTGRESQL, List.of("ID"))
          .withPropertyValues("scs-outbox.publishing.compaction.enabled=false")
          .run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).doesNotHaveBean(JdbcCompactionSchemaValidator.class);
            assertThat(context.getBean("outboxMessageRepository"))
                .isNotInstanceOf(CompactingJdbcOutboxMessageRepository.class);
          });
    }
  }

  @Nested
  class Enabled {

    @Test
    void creates_postgresql_compacting_repositories_and_validator_when_enabled() throws SQLException {
      JdbcCompactionAutoConfigurationTest.this.contextRunnerWith(
          JdbcDatabaseType.POSTGRESQL, List.of("id", "compaction_key", "compaction_seq"))
          .withPropertyValues("scs-outbox.publishing.compaction.enabled=true")
          .run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).hasSingleBean(JdbcCompactionSchemaValidator.class);
            assertThat(context.getBean("outboxMessageRepository"))
                .isInstanceOf(CompactingPostgresqlJdbcOutboxMessageRepository.class);
            assertThat(context.getBean("publishingOutboxMessageRepository"))
                .isInstanceOf(CompactingPostgresqlJdbcOutboxMessageRepository.class);
          });
    }

    @Test
    void creates_mariadb_compacting_repositories_when_enabled() throws SQLException {
      JdbcCompactionAutoConfigurationTest.this.contextRunnerWith(
          JdbcDatabaseType.MARIADB, List.of("ID", "COMPACTION_KEY", "COMPACTION_SEQ"))
          .withPropertyValues("scs-outbox.publishing.compaction.enabled=true")
          .run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).hasSingleBean(JdbcCompactionSchemaValidator.class);
            assertThat(context.getBean("outboxMessageRepository"))
                .isInstanceOf(CompactingMariadbJdbcOutboxMessageRepository.class);
            assertThat(context.getBean("publishingOutboxMessageRepository"))
                .isInstanceOf(CompactingMariadbJdbcOutboxMessageRepository.class);
          });
    }

    @Test
    void fails_context_startup_when_required_compaction_columns_are_missing() throws SQLException {
      JdbcCompactionAutoConfigurationTest.this.contextRunnerWith(
          JdbcDatabaseType.POSTGRESQL, List.of("id", "destination", "payload"))
          .withPropertyValues("scs-outbox.publishing.compaction.enabled=true")
          .run(context -> {
            assertThat(context).hasFailed();
            assertThat(context.getStartupFailure())
                .hasRootCauseInstanceOf(IllegalStateException.class)
                .hasStackTraceContaining("COMPACTION_KEY");
          });
    }
  }

  private static DataSource mockDataSourceWithColumns(final List<String> columnNames) throws SQLException {
    final DataSource dataSource = mock(DataSource.class);
    final Connection connection = mock(Connection.class);
    final DatabaseMetaData metaData = mock(DatabaseMetaData.class);
    final ResultSet rs = mock(ResultSet.class);

    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.getCatalog()).thenReturn("db");
    when(connection.getMetaData()).thenReturn(metaData);
    when(metaData.getColumns(any(), any(), any(), any())).thenReturn(rs);

    final int[] index = {-1};
    when(rs.next()).thenAnswer(inv -> {
      index[0]++;
      return index[0] < columnNames.size();
    });
    when(rs.getString("COLUMN_NAME")).thenAnswer(inv -> columnNames.get(index[0]));
    return dataSource;
  }
}
