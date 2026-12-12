package dev.inditex.scsoutbox.mongodb.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import dev.inditex.scsoutbox.mongodb.CompactingMongoDbOutboxMessageRepository;
import dev.inditex.scsoutbox.mongodb.MongoDbOutboxMessageRepository;
import dev.inditex.scsoutbox.serialization.OutboxMessageSerializer;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.data.mongodb.core.MongoTemplate;

class MongoDbCompactionAutoConfigurationTest {

  private final ApplicationContextRunner baseContextRunner = new ApplicationContextRunner()
      .withConfiguration(AutoConfigurations.of(
          MongoDbCompactionAutoConfiguration.class,
          MongoDbOutboxAutoConfiguration.class))
      .withBean(MongoTemplate.class, () -> mock(MongoTemplate.class), bd -> bd.setPrimary(true))
      .withBean(OutboxMessageSerializer.class, () -> mock(OutboxMessageSerializer.class));

  @Nested
  class Disabled {

    @Test
    void creates_standard_repositories_when_property_is_missing() {
      MongoDbCompactionAutoConfigurationTest.this.baseContextRunner
          .run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context.getBean("outboxMessageRepository"))
                .isExactlyInstanceOf(MongoDbOutboxMessageRepository.class);
            assertThat(context.getBean("publishingOutboxMessageRepository"))
                .isExactlyInstanceOf(MongoDbOutboxMessageRepository.class);
          });
    }

    @Test
    void creates_standard_repositories_when_property_is_false() {
      MongoDbCompactionAutoConfigurationTest.this.baseContextRunner
          .withPropertyValues("scs-outbox.publishing.compaction.enabled=false")
          .run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context.getBean("outboxMessageRepository"))
                .isExactlyInstanceOf(MongoDbOutboxMessageRepository.class);
            assertThat(context.getBean("publishingOutboxMessageRepository"))
                .isExactlyInstanceOf(MongoDbOutboxMessageRepository.class);
          });
    }
  }

  @Nested
  class Enabled {

    @Test
    void creates_compacting_repositories_when_enabled() {
      MongoDbCompactionAutoConfigurationTest.this.baseContextRunner
          .withPropertyValues("scs-outbox.publishing.compaction.enabled=true")
          .run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context.getBean("outboxMessageRepository"))
                .isInstanceOf(CompactingMongoDbOutboxMessageRepository.class);
            assertThat(context.getBean("publishingOutboxMessageRepository"))
                .isInstanceOf(CompactingMongoDbOutboxMessageRepository.class);
          });
    }

    @Test
    void uses_dedicated_publishing_mongo_template_when_configured() {
      final MongoTemplate dedicatedTemplate = mock(MongoTemplate.class);

      MongoDbCompactionAutoConfigurationTest.this.baseContextRunner
          .withPropertyValues("scs-outbox.publishing.compaction.enabled=true")
          .withBean(MongoDbOutboxAutoConfiguration.OUTBOX_PUBLISHING_MONGOTEMPLATE_BEAN_NAME,
              MongoTemplate.class, () -> dedicatedTemplate)
          .run(context -> {
            assertThat(context).hasNotFailed();
            final CompactingMongoDbOutboxMessageRepository captureRepo =
                context.getBean("outboxMessageRepository", CompactingMongoDbOutboxMessageRepository.class);
            final CompactingMongoDbOutboxMessageRepository publishingRepo =
                context.getBean("publishingOutboxMessageRepository", CompactingMongoDbOutboxMessageRepository.class);
            assertThat(captureRepo).extracting("mongoTemplate").isNotSameAs(dedicatedTemplate);
            assertThat(publishingRepo).extracting("mongoTemplate").isSameAs(dedicatedTemplate);
          });
    }
  }
}
