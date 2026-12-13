package dev.inditex.scsoutbox.mongodb.config;

import static dev.inditex.scsoutbox.config.OutboxAutoConfiguration.OUTBOX_MESSAGE_REPOSITORY_BEAN_NAME;
import static dev.inditex.scsoutbox.config.OutboxAutoConfiguration.PUBLISHING_OUTBOX_MESSAGE_REPOSITORY_BEAN_NAME;

import dev.inditex.scsoutbox.OutboxMessageRepository;
import dev.inditex.scsoutbox.config.OutboxAutoConfiguration;
import dev.inditex.scsoutbox.mongodb.CompactingMongoDbOutboxMessageRepository;
import dev.inditex.scsoutbox.mongodb.OutboxMongoTemplateProvider;
import dev.inditex.scsoutbox.serialization.OutboxMessageSerializer;

import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.data.mongodb.core.MongoTemplate;

/**
 * Opt-in auto-configuration for database-native MongoDB outbox compaction.
 *
 * <p>None of the beans declared here are created unless {@code scs-outbox.publishing.compaction.enabled=true} is configured.
 */
@Slf4j
@AutoConfiguration(before = {MongoDbOutboxAutoConfiguration.class, OutboxAutoConfiguration.class})
@ConditionalOnProperty(value = "scs-outbox.publishing.compaction.enabled", havingValue = "true", matchIfMissing = false)
@EnableConfigurationProperties({MongoDbProperties.class})
public class MongoDbCompactionAutoConfiguration {

  /**
   * Creates the compacting capture repository backed by the primary {@link MongoTemplate}.
   *
   * @param templateProvider provider supplying the primary MongoTemplate
   * @param outboxMessageSerializer serializer used for headers and payloads
   * @param properties MongoDB outbox configuration properties
   * @return the compacting capture repository
   */
  @Bean(OUTBOX_MESSAGE_REPOSITORY_BEAN_NAME)
  public OutboxMessageRepository compactingOutboxMessageRepository(
      final OutboxMongoTemplateProvider templateProvider,
      final OutboxMessageSerializer outboxMessageSerializer,
      final MongoDbProperties properties) {

    final MongoTemplate mongoTemplate = templateProvider.getPrimary();

    log.info("Creating compacting capture OutboxMessageRepository");

    return new CompactingMongoDbOutboxMessageRepository(mongoTemplate, outboxMessageSerializer, properties);
  }

  /**
   * Creates the compacting publishing repository backed by the dedicated publishing {@link MongoTemplate} (or primary fallback).
   *
   * @param templateProvider provider supplying the publishing MongoTemplate
   * @param outboxMessageSerializer serializer used for headers and payloads
   * @param properties MongoDB outbox configuration properties
   * @return the compacting publishing repository
   */
  @Bean(PUBLISHING_OUTBOX_MESSAGE_REPOSITORY_BEAN_NAME)
  public OutboxMessageRepository compactingPublishingOutboxMessageRepository(
      final OutboxMongoTemplateProvider templateProvider,
      final OutboxMessageSerializer outboxMessageSerializer,
      final MongoDbProperties properties) {

    final MongoTemplate mongoTemplate = templateProvider.getDedicatedForPublishing();

    log.info("Creating compacting publishing OutboxMessageRepository");

    return new CompactingMongoDbOutboxMessageRepository(mongoTemplate, outboxMessageSerializer, properties);
  }
}
