package dev.inditex.scsoutbox.it.jdbc;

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
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.annotation.DirtiesContext.ClassMode;
import org.springframework.test.context.NestedTestConfiguration;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.support.TransactionTemplate;

class CompactionJdbcIT {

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
  }

  @Nested
  @NestedTestConfiguration(OVERRIDE)
  @SpringBootTest(
      classes = BaseTestConfig.class,
      properties = {
          "spring.docker.compose.enabled=true",
          "spring.docker.compose.skip.in-tests=false",
          "app.scheduling.enable=false",
          "scs-outbox.jdbc.table-name=scs_outbox_compacted",
          "scs-outbox.publishing.after-commit=false",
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
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private CopyOnWriteArrayList<String> receivedMessages;

    @MockitoSpyBean
    private OutboxMessageSender outboxMessageSender;

    @BeforeEach
    void setUp() {
      reset(this.outboxMessageSender);
      this.jdbcTemplate.execute("DELETE FROM scs_outbox_compacted");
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

      // All 6 rows exist in DB before publishing
      assertThat(this.countPending()).isEqualTo(6L);

      // Batch size is 2; first run compacts across ALL 6 rows -> publishes keyless-1 and B-2
      this.outboxPublishingTask.run();
      await()
          .atMost(10, TimeUnit.SECONDS)
          .untilAsserted(
              () -> assertThat(this.receivedMessages).containsExactly("keyless-1", "B-2"));

      // Second run publishes A-3 and deletes A-1, A-2, A-3 atomically
      this.outboxPublishingTask.run();
      await()
          .atMost(10, TimeUnit.SECONDS)
          .untilAsserted(
              () -> assertThat(this.receivedMessages).containsExactly("keyless-1", "B-2", "A-3"));

      assertThat(this.countPending()).isZero();
    }

    @Test
    void failed_publish_keeps_superseded_rows_intact_until_retry_succeeds() {
      this.sendWithKey("key-retry", "R-1");
      this.sendWithKey("key-retry", "R-2");
      this.sendWithKey("key-retry", "R-3");
      assertThat(this.countPending()).isEqualTo(3L);

      // Simulate broker publish failure
      doReturn(false).when(this.outboxMessageSender).send(any());
      this.outboxPublishingTask.run();

      // Nothing deleted on failure
      assertThat(this.countPending()).isEqualTo(3L);
      assertThat(this.receivedMessages).isEmpty();

      // Another newer update arrives before retry
      this.sendWithKey("key-retry", "R-4");
      assertThat(this.countPending()).isEqualTo(4L);

      // Retry succeeds -> only R-4 published and all 4 rows removed
      reset(this.outboxMessageSender);
      this.outboxPublishingTask.run();

      await()
          .atMost(10, TimeUnit.SECONDS)
          .untilAsserted(() -> assertThat(this.receivedMessages).containsExactly("R-4"));
      assertThat(this.countPending()).isZero();
    }

    private void sendWithKey(final String key, final String payload) {
      final Message<String> msg =
          MessageBuilder.withPayload(payload).setHeader(KafkaHeaders.KEY, key).build();
      this.transactionTemplate.execute(status -> this.streamBridge.send("output", msg));
    }

    private void sendKeyless(final String payload) {
      this.transactionTemplate.execute(status -> this.streamBridge.send("output", payload));
    }

    private long countPending() {
      final Long count =
          this.jdbcTemplate.queryForObject("SELECT COUNT(*) FROM scs_outbox_compacted", Long.class);
      return count != null ? count : 0L;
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
          "scs-outbox.jdbc.table-name=scs_outbox_compacted",
          "scs-outbox.publishing.after-commit=false",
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
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private CopyOnWriteArrayList<String> receivedMessages;

    @BeforeEach
    void setUp() {
      this.jdbcTemplate.execute("DELETE FROM scs_outbox_compacted");
      this.receivedMessages.clear();
    }

    @Test
    void respects_custom_compaction_filter_and_composite_key_extractor() {
      // Compactable "Updated" events for same key -> compact to latest ("updated-2")
      this.send("order-1", "OrderUpdated", true, "updated-1");
      this.send("order-1", "OrderUpdated", true, "updated-2");
      // Different eventType for same key -> separate compaction group, NOT compacted with
      // OrderUpdated
      this.send("order-1", "OrderShipped", true, "shipped-1");
      // Non-compactable event (compactable=false) -> never compacted even if duplicated
      this.send("order-1", "OrderAudit", false, "audit-1");
      this.send("order-1", "OrderAudit", false, "audit-2");

      this.outboxPublishingTask.run();

      await()
          .atMost(10, TimeUnit.SECONDS)
          .untilAsserted(() -> assertThat(this.receivedMessages)
              .containsExactly("updated-2", "shipped-1", "audit-1", "audit-2"));

      final Long remaining =
          this.jdbcTemplate.queryForObject("SELECT COUNT(*) FROM scs_outbox_compacted", Long.class);
      assertThat(remaining).isZero();
    }

    private void send(
        final String key, final String eventType, final boolean compactable, final String payload) {
      final Message<String> msg =
          MessageBuilder.withPayload(payload)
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
          "scs-outbox.jdbc.table-name=scs_outbox_compacted",
          "scs-outbox.publishing.after-commit=false",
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
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private CopyOnWriteArrayList<String> receivedMessages;

    @BeforeEach
    void setUp() {
      this.jdbcTemplate.execute("DELETE FROM scs_outbox_compacted");
      this.receivedMessages.clear();
    }

    @Test
    void does_not_compact_messages_not_matching_any_configured_inclusion() {
      this.sendWithKey("key-A", "A-1");
      this.sendWithKey("key-A", "A-2");
      this.sendWithKey("key-A", "A-3");

      final Long nonNullKeys = this.jdbcTemplate.queryForObject(
          "SELECT COUNT(*) FROM scs_outbox_compacted WHERE COMPACTION_KEY IS NOT NULL", Long.class);
      assertThat(nonNullKeys).isZero();

      this.outboxPublishingTask.run();

      await().atMost(10, TimeUnit.SECONDS)
          .untilAsserted(() -> assertThat(this.receivedMessages).containsExactly("A-1", "A-2", "A-3"));

      final Long remaining = this.jdbcTemplate.queryForObject("SELECT COUNT(*) FROM scs_outbox_compacted", Long.class);
      assertThat(remaining).isZero();
    }

    private void sendWithKey(final String key, final String payload) {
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
          "scs-outbox.jdbc.table-name=scs_outbox_compacted",
          "scs-outbox.publishing.after-commit=false",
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
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private CopyOnWriteArrayList<String> receivedMessages;

    @BeforeEach
    void setUp() {
      this.jdbcTemplate.execute("DELETE FROM scs_outbox_compacted");
      this.receivedMessages.clear();
    }

    @Test
    void does_not_compact_messages_matching_configured_exclusion() {
      this.sendWithKey("key-A", "E-1");
      this.sendWithKey("key-A", "E-2");
      this.sendWithKey("key-A", "E-3");

      final Long nonNullKeys = this.jdbcTemplate.queryForObject(
          "SELECT COUNT(*) FROM scs_outbox_compacted WHERE COMPACTION_KEY IS NOT NULL", Long.class);
      assertThat(nonNullKeys).isZero();

      this.outboxPublishingTask.run();

      await().atMost(10, TimeUnit.SECONDS)
          .untilAsserted(() -> assertThat(this.receivedMessages).containsExactly("E-1", "E-2", "E-3"));

      final Long remaining = this.jdbcTemplate.queryForObject("SELECT COUNT(*) FROM scs_outbox_compacted", Long.class);
      assertThat(remaining).isZero();
    }

    private void sendWithKey(final String key, final String payload) {
      final Message<String> msg = MessageBuilder.withPayload(payload)
          .setHeader(KafkaHeaders.KEY, key)
          .build();
      this.transactionTemplate.execute(status -> this.streamBridge.send("output", msg));
    }
  }
}
