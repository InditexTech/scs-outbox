package dev.inditex.scsoutbox.jdbc.config;

import static dev.inditex.scsoutbox.config.OutboxAutoConfiguration.OUTBOX_MESSAGE_REPOSITORY_BEAN_NAME;
import static dev.inditex.scsoutbox.config.OutboxAutoConfiguration.PUBLISHING_OUTBOX_MESSAGE_REPOSITORY_BEAN_NAME;

import javax.sql.DataSource;

import dev.inditex.scsoutbox.OutboxMessageRepository;
import dev.inditex.scsoutbox.config.OutboxAutoConfiguration;
import dev.inditex.scsoutbox.jdbc.CompactingJdbcOutboxMessageRepositoryFactory;
import dev.inditex.scsoutbox.jdbc.DataSourceMetadata;
import dev.inditex.scsoutbox.jdbc.DbSchemaResolver;
import dev.inditex.scsoutbox.jdbc.JdbcCompactionSchemaValidator;
import dev.inditex.scsoutbox.jdbc.OutboxDataSourceProvider;
import dev.inditex.scsoutbox.jdbc.SchemaName;
import dev.inditex.scsoutbox.jdbc.Table;
import dev.inditex.scsoutbox.jdbc.TableName;
import dev.inditex.scsoutbox.serialization.OutboxMessageSerializer;

import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Opt-in auto-configuration for database-native JDBC outbox compaction.
 *
 * <p>None of the beans declared here are created unless {@code scs-outbox.publishing.compaction.enabled=true} is configured.
 */
@Slf4j
@AutoConfiguration(
    before = {JdbcOutboxAutoConfiguration.class, OutboxAutoConfiguration.class},
    after = JdbcDataSourceAutoConfiguration.class)
@ConditionalOnProperty(value = "scs-outbox.publishing.compaction.enabled", havingValue = "true", matchIfMissing = false)
@EnableConfigurationProperties({JdbcProperties.class})
public class JdbcCompactionAutoConfiguration {

  /**
   * Creates the startup schema validator verifying compaction columns exist on the primary outbox table.
   *
   * @param dataSourceProvider provider supplying the primary data source and metadata
   * @param properties JDBC outbox configuration properties
   * @return the schema validator bean
   */
  @Bean
  @ConditionalOnMissingBean
  public JdbcCompactionSchemaValidator jdbcCompactionSchemaValidator(
      final OutboxDataSourceProvider dataSourceProvider,
      final JdbcProperties properties) {
    final DataSource dataSource = dataSourceProvider.getPrimary();
    final Table table = resolveTable(dataSourceProvider.getPrimaryDataSourceMetadata(), properties);
    return new JdbcCompactionSchemaValidator(dataSource, table);
  }

  /**
   * Creates the compacting capture repository backed by the primary data source.
   *
   * @param dataSourceProvider provider supplying the primary data source and metadata
   * @param properties JDBC outbox configuration properties
   * @param outboxMessageSerializer serializer used for headers and payloads
   * @return the compacting capture repository
   */
  @Bean(OUTBOX_MESSAGE_REPOSITORY_BEAN_NAME)
  public OutboxMessageRepository compactingOutboxMessageRepository(
      final OutboxDataSourceProvider dataSourceProvider,
      final JdbcProperties properties,
      final OutboxMessageSerializer outboxMessageSerializer) {

    final DataSource dataSource = dataSourceProvider.getPrimary();
    final DataSourceMetadata metadata = dataSourceProvider.getPrimaryDataSourceMetadata();
    final Table table = resolveTable(metadata, properties);

    log.info("Creating compacting capture OutboxMessageRepository for table: {}", table.getQualifiedTableName());

    return CompactingJdbcOutboxMessageRepositoryFactory.create(
        new JdbcTemplate(dataSource),
        metadata,
        table,
        outboxMessageSerializer);
  }

  /**
   * Creates the compacting publishing repository backed by the dedicated publishing data source (or primary fallback).
   *
   * @param dataSourceProvider provider supplying the publishing data source and metadata
   * @param properties JDBC outbox configuration properties
   * @param outboxMessageSerializer serializer used for headers and payloads
   * @return the compacting publishing repository
   */
  @Bean(PUBLISHING_OUTBOX_MESSAGE_REPOSITORY_BEAN_NAME)
  public OutboxMessageRepository compactingPublishingOutboxMessageRepository(
      final OutboxDataSourceProvider dataSourceProvider,
      final JdbcProperties properties,
      final OutboxMessageSerializer outboxMessageSerializer) {

    final DataSource dataSource = dataSourceProvider.getDedicatedForPublishing();
    final DataSourceMetadata metadata = dataSourceProvider.getDedicatedForPublishingDataSourceMetadata();
    final Table table = resolveTable(metadata, properties);

    log.info("Creating compacting publishing OutboxMessageRepository for table: {}", table.getQualifiedTableName());

    return CompactingJdbcOutboxMessageRepositoryFactory.create(
        new JdbcTemplate(dataSource),
        metadata,
        table,
        outboxMessageSerializer);
  }

  private static Table resolveTable(final DataSourceMetadata metadata, final JdbcProperties properties) {
    final DbSchemaResolver dbSchemaResolver = new DbSchemaResolver(metadata);
    final String schemaName = dbSchemaResolver.resolve(properties.getSchema());
    final String tableName = properties.getTableName();
    return new Table(new SchemaName(schemaName), new TableName(tableName));
  }
}
