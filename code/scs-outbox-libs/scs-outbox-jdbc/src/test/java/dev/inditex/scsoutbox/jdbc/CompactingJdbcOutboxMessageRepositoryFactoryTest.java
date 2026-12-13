package dev.inditex.scsoutbox.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import dev.inditex.scsoutbox.jdbc.DataSourceMetadata.JdbcDatabaseType;
import dev.inditex.scsoutbox.serialization.OutboxMessageSerializer;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

class CompactingJdbcOutboxMessageRepositoryFactoryTest {

  private JdbcTemplate jdbcTemplate;

  private DataSourceMetadata dataSourceMetadata;

  private Table table;

  private OutboxMessageSerializer serializer;

  @BeforeEach
  void setUp() {
    this.jdbcTemplate = mock(JdbcTemplate.class);
    this.dataSourceMetadata = mock(DataSourceMetadata.class);
    this.table = new Table(new SchemaName("public"), new TableName("scs_outbox"));
    this.serializer = mock(OutboxMessageSerializer.class);
  }

  @Test
  void creates_postgresql_compacting_repository_for_postgresql() {
    when(this.dataSourceMetadata.getDatabaseType()).thenReturn(JdbcDatabaseType.POSTGRESQL);

    final CompactingJdbcOutboxMessageRepository repo = CompactingJdbcOutboxMessageRepositoryFactory.create(
        this.jdbcTemplate, this.dataSourceMetadata, this.table, this.serializer);

    assertThat(repo).isInstanceOf(CompactingPostgresqlJdbcOutboxMessageRepository.class);
  }

  @Test
  void creates_mariadb_compacting_repository_for_mariadb() {
    when(this.dataSourceMetadata.getDatabaseType()).thenReturn(JdbcDatabaseType.MARIADB);

    final CompactingJdbcOutboxMessageRepository repo = CompactingJdbcOutboxMessageRepositoryFactory.create(
        this.jdbcTemplate, this.dataSourceMetadata, this.table, this.serializer);

    assertThat(repo).isInstanceOf(CompactingMariadbJdbcOutboxMessageRepository.class);
  }

  @Test
  void creates_generic_compacting_repository_for_other_database_types() {
    when(this.dataSourceMetadata.getDatabaseType()).thenReturn(JdbcDatabaseType.OTHER);

    final CompactingJdbcOutboxMessageRepository repo = CompactingJdbcOutboxMessageRepositoryFactory.create(
        this.jdbcTemplate, this.dataSourceMetadata, this.table, this.serializer);

    assertThat(repo)
        .isExactlyInstanceOf(CompactingJdbcOutboxMessageRepository.class);
  }
}
