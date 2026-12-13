package dev.inditex.scsoutbox.it.mongo;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.reset;
import static org.springframework.test.context.NestedTestConfiguration.EnclosingConfiguration.OVERRIDE;

import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import dev.inditex.scsoutbox.compaction.CompactionFilter;
import dev.inditex.scsoutbox.compaction.CompactionKeyExtractor;
import dev.inditex.scsoutbox.publish.OutboxMessageSender;
import dev.inditex.scsoutbox.publish.OutboxPublishingTask;

import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.annotation.DirtiesContext.ClassMode;
import org.springframework.test.context.NestedTestConfiguration;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.support.TransactionTemplate;

class CompactionMongodbIT {

  @Configuration
  @EnableAutoConfiguration
  @EnableTransactionManagement
  @Slf4j
  static class BaseTestConfig {

    @Bean
    public CopyOnWriteArrayList<String> receivedMessages() {
      return new CopyOnWriteArrayList<>();
    }

    @Bean
    public Consumer<String> myConsumer(final CopyOnWriteArrayList<String> receivedMessages) {
      return value -> {
        log.info("Consumer received: {}", value);
        receivedMessages.add(value);
      };
    }

    @Bean
    MongoTransactionManager transactionManager(final MongoDatabaseFactory dbFactory) {
      return new MongoTransactionManager(dbFactory);
    }
  }

  @Nested
  @NestedTestConfiguration(OVERRIDE)
  @SpringBootTest(
      classes = BaseTestConfig.class,
      properties = {
          "spring.docker.compose.enabled=true",
          "spring.docker.compose.skip.in-tests=false",
          "app.scheduling.enable=false",
          "scs-outbox.publishing.after-commit=false",
          "scs-outbox.publishing.archive.enabled=false",
          "scs-outbox.publishing.batch-size=2",
          "scs-outbox.publishing.compaction.enabled=true",
          "scs-outbox.publishing.compaction.inclusions=outbox",
          "spring.cloud.stream.kafka.bindings.output.producer.configuration.key.serializer=org.apache.kafka.common.serialization.StringSerializer"
      })
  @DirtiesContext(classMode = ClassMode.AFTER_CLASS)
  class DefaultKafkaKeyCompaction {

    @Autowired
    private StreamBridge streamBridge;

    @Autowired
    private TransactionTemplate transactionTemplate;

    @Autowired
    private OutboxPublishingTask outboxPublishingTask;

    @Autowired
    private MongoTemplate mongoTemplate;

    @Autowired
    private CopyOnWriteArrayList<String> receivedMessages;

    @MockitoSpyBean
    private OutboxMessageSender outboxMessageSender;

    @BeforeEach
    void setUp() {
      reset(this.outboxMessageSender);
      this.mongoTemplate.remove(new Query(), "SCS_OUTBOX");
      this.receivedMessages.clear();
    }

    @Test
    void compacts_across_more_messages_than_batch_size_preserving_order_and_keyless_messages() {
      this.sendWithKey("key-A", "A-1");
      this.sendWithKey("key-B", "B-1");
      this.sendWithKey("key-A", "A-2");
      this.sendKeyless("keyless-1");
      this.sendWithKey("key-B", "B-2");
      this.sendWithKey("key-A", "A-3");

      assertThat(this.countPending()).isEqualTo(6L);

      // First run (batch-size=2) compacts across all 6 docs -> publishes keyless-1 and B-2
      this.outboxPublishingTask.run();
      await().atMost(10, TimeUnit.SECONDS)
          .untilAsserted(() -> assertThat(this.receivedMessages).containsExactly("keyless-1", "B-2"));

      // Second run publishes A-3 and deletes A-1, A-2, A-3
      this.outboxPublishingTask.run();
      await().atMost(10, TimeUnit.SECONDS)
          .untilAsserted(() -> assertThat(this.receivedMessages).containsExactly("keyless-1", "B-2", "A-3"));

      assertThat(this.countPending()).isZero();
    }

    @Test
    void failed_publish_keeps_superseded_documents_intact_until_retry_succeeds() {
      this.sendWithKey("key-retry", "R-1");
      this.sendWithKey("key-retry", "R-2");
      this.sendWithKey("key-retry", "R-3");
      assertThat(this.countPending()).isEqualTo(3L);

      doReturn(false).when(this.outboxMessageSender).send(any());
      this.outboxPublishingTask.run();

      assertThat(this.countPending()).isEqualTo(3L);
      assertThat(this.receivedMessages).isEmpty();

      this.sendWithKey("key-retry", "R-4");
      assertThat(this.countPending()).isEqualTo(4L);

      reset(this.outboxMessageSender);
      this.outboxPublishingTask.run();

      await().atMost(10, TimeUnit.SECONDS)
          .untilAsserted(() -> assertThat(this.receivedMessages).containsExactly("R-4"));
      assertThat(this.countPending()).isZero();
    }

    private void sendWithKey(final String key, final String payload) {
      pauseForMillisecondClock();
      final Message<String> msg = MessageBuilder.withPayload(payload)
          .setHeader(KafkaHeaders.KEY, key)
          .build();
      this.transactionTemplate.execute(status -> this.streamBridge.send("output", msg));
    }

    private void sendKeyless(final String payload) {
      pauseForMillisecondClock();
      this.transactionTemplate.execute(status -> this.streamBridge.send("output", payload));
    }

    private long countPending() {
      return this.mongoTemplate.count(new Query(), "SCS_OUTBOX");
    }
  }

  @Configuration
  @EnableAutoConfiguration
  @EnableTransactionManagement
  static class CustomFilteringConfig extends BaseTestConfig {

    @Bean
    public CompactionFilter customCompactionFilter() {
      return message -> Boolean.TRUE.equals(message.getHeaders().get("compactable"));
    }

    @Bean
    public CompactionKeyExtractor customCompactionKeyExtractor() {
      return message -> {
        final Object key = message.getHeaders().get(KafkaHeaders.KEY);
        final Object eventType = message.getHeaders().get("eventType");
        if (key == null || eventType == null) {
          return Optional.empty();
        }
        return Optional.of(eventType + ":" + key);
      };
    }
  }

  @Nested
  @NestedTestConfiguration(OVERRIDE)
  @SpringBootTest(
      classes = CustomFilteringConfig.class,
      properties = {
          "spring.docker.compose.enabled=true",
          "spring.docker.compose.skip.in-tests=false",
          "app.scheduling.enable=false",
          "scs-outbox.publishing.after-commit=false",
          "scs-outbox.publishing.archive.enabled=false",
          "scs-outbox.publishing.batch-size=10",
          "scs-outbox.publishing.compaction.enabled=true",
          "spring.cloud.stream.kafka.bindings.output.producer.configuration.key.serializer=org.apache.kafka.common.serialization.StringSerializer"
      })
  @DirtiesContext(classMode = ClassMode.AFTER_CLASS)
  class CustomFilterAndKeyExtractor {

    @Autowired
    private StreamBridge streamBridge;

    @Autowired
    private TransactionTemplate transactionTemplate;

    @Autowired
    private OutboxPublishingTask outboxPublishingTask;

    @Autowired
    private MongoTemplate mongoTemplate;

    @Autowired
    private CopyOnWriteArrayList<String> receivedMessages;

    @BeforeEach
    void setUp() {
      this.mongoTemplate.remove(new Query(), "SCS_OUTBOX");
      this.receivedMessages.clear();
    }

    @Test
    void respects_custom_compaction_filter_and_composite_key_extractor() {
      this.send("order-1", "OrderUpdated", true, "updated-1");
      this.send("order-1", "OrderUpdated", true, "updated-2");
      this.send("order-1", "OrderShipped", true, "shipped-1");
      this.send("order-1", "OrderAudit", false, "audit-1");
      this.send("order-1", "OrderAudit", false, "audit-2");

      this.outboxPublishingTask.run();

      await().atMost(10, TimeUnit.SECONDS)
          .untilAsserted(() -> assertThat(this.receivedMessages)
              .containsExactly("updated-2", "shipped-1", "audit-1", "audit-2"));

      assertThat(this.mongoTemplate.count(new Query(), "SCS_OUTBOX")).isZero();
    }

    private void send(final String key, final String eventType, final boolean compactable, final String payload) {
      pauseForMillisecondClock();
      final Message<String> msg = MessageBuilder.withPayload(payload)
          .setHeader(KafkaHeaders.KEY, key)
          .setHeader("eventType", eventType)
          .setHeader("compactable", compactable)
          .build();
      this.transactionTemplate.execute(status -> this.streamBridge.send("output", msg));
    }
  }

  @Nested
  @NestedTestConfiguration(OVERRIDE)
  @SpringBootTest(
      classes = BaseTestConfig.class,
      properties = {
          "spring.docker.compose.enabled=true",
          "spring.docker.compose.skip.in-tests=false",
          "app.scheduling.enable=false",
          "scs-outbox.publishing.after-commit=false",
          "scs-outbox.publishing.archive.enabled=false",
          "scs-outbox.publishing.batch-size=10",
          "scs-outbox.publishing.compaction.enabled=true",
          "scs-outbox.publishing.compaction.inclusions=other-topic",
          "spring.cloud.stream.kafka.bindings.output.producer.configuration.key.serializer=org.apache.kafka.common.serialization.StringSerializer"
      })
  @DirtiesContext(classMode = ClassMode.AFTER_CLASS)
  class NonMatchingInclusions {

    @Autowired
    private StreamBridge streamBridge;

    @Autowired
    private TransactionTemplate transactionTemplate;

    @Autowired
    private OutboxPublishingTask outboxPublishingTask;

    @Autowired
    private MongoTemplate mongoTemplate;

    @Autowired
    private CopyOnWriteArrayList<String> receivedMessages;

    @BeforeEach
    void setUp() {
      this.mongoTemplate.remove(new Query(), "SCS_OUTBOX");
      this.receivedMessages.clear();
    }

    @Test
    void does_not_compact_messages_not_matching_any_configured_inclusion() {
      this.sendWithKey("key-A", "A-1");
      this.sendWithKey("key-A", "A-2");
      this.sendWithKey("key-A", "A-3");

      final long nonNullKeys = this.mongoTemplate.count(
          new Query(Criteria.where("compactionKey").ne(null)), "SCS_OUTBOX");
      assertThat(nonNullKeys).isZero();

      this.outboxPublishingTask.run();

      await().atMost(10, TimeUnit.SECONDS)
          .untilAsserted(() -> assertThat(this.receivedMessages).containsExactly("A-1", "A-2", "A-3"));

      assertThat(this.mongoTemplate.count(new Query(), "SCS_OUTBOX")).isZero();
    }

    private void sendWithKey(final String key, final String payload) {
      pauseForMillisecondClock();
      final Message<String> msg = MessageBuilder.withPayload(payload)
          .setHeader(KafkaHeaders.KEY, key)
          .build();
      this.transactionTemplate.execute(status -> this.streamBridge.send("output", msg));
    }
  }

  @Nested
  @NestedTestConfiguration(OVERRIDE)
  @SpringBootTest(
      classes = BaseTestConfig.class,
      properties = {
          "spring.docker.compose.enabled=true",
          "spring.docker.compose.skip.in-tests=false",
          "app.scheduling.enable=false",
          "scs-outbox.publishing.after-commit=false",
          "scs-outbox.publishing.archive.enabled=false",
          "scs-outbox.publishing.batch-size=10",
          "scs-outbox.publishing.compaction.enabled=true",
          "scs-outbox.publishing.compaction.inclusions=regex:.*",
          "scs-outbox.publishing.compaction.exclusions=outbox",
          "spring.cloud.stream.kafka.bindings.output.producer.configuration.key.serializer=org.apache.kafka.common.serialization.StringSerializer"
      })
  @DirtiesContext(classMode = ClassMode.AFTER_CLASS)
  class MatchingExclusions {

    @Autowired
    private StreamBridge streamBridge;

    @Autowired
    private TransactionTemplate transactionTemplate;

    @Autowired
    private OutboxPublishingTask outboxPublishingTask;

    @Autowired
    private MongoTemplate mongoTemplate;

    @Autowired
    private CopyOnWriteArrayList<String> receivedMessages;

    @BeforeEach
    void setUp() {
      this.mongoTemplate.remove(new Query(), "SCS_OUTBOX");
      this.receivedMessages.clear();
    }

    @Test
    void does_not_compact_messages_matching_configured_exclusion() {
      this.sendWithKey("key-A", "E-1");
      this.sendWithKey("key-A", "E-2");
      this.sendWithKey("key-A", "E-3");

      final long nonNullKeys = this.mongoTemplate.count(
          new Query(Criteria.where("compactionKey").ne(null)), "SCS_OUTBOX");
      assertThat(nonNullKeys).isZero();

      this.outboxPublishingTask.run();

      await().atMost(10, TimeUnit.SECONDS)
          .untilAsserted(() -> assertThat(this.receivedMessages).containsExactly("E-1", "E-2", "E-3"));

      assertThat(this.mongoTemplate.count(new Query(), "SCS_OUTBOX")).isZero();
    }

    private void sendWithKey(final String key, final String payload) {
      pauseForMillisecondClock();
      final Message<String> msg = MessageBuilder.withPayload(payload)
          .setHeader(KafkaHeaders.KEY, key)
          .build();
      this.transactionTemplate.execute(status -> this.streamBridge.send("output", msg));
    }
  }

  private static void pauseForMillisecondClock() {
    final long startMillis = System.currentTimeMillis();
    await()
        .pollInterval(1, TimeUnit.MILLISECONDS)
        .atMost(1, TimeUnit.SECONDS)
        .until(() -> System.currentTimeMillis() > startMillis);
  }
}
