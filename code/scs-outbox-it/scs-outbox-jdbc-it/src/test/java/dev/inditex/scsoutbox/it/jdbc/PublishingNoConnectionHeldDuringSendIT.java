package dev.inditex.scsoutbox.it.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.verify;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import dev.inditex.scsoutbox.OutboxMessage;
import dev.inditex.scsoutbox.OutboxMessageRepository;
import dev.inditex.scsoutbox.config.OutboxAutoConfiguration;
import dev.inditex.scsoutbox.publish.OutboxMessageSender;
import dev.inditex.scsoutbox.publish.OutboxPublishingTask;
import dev.inditex.scsoutbox.publish.OutboxPublishingTaskReport;

import com.zaxxer.hikari.HikariDataSource;
import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.Test;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.jdbc.autoconfigure.JdbcConnectionDetails;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.annotation.DirtiesContext.ClassMode;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Integration test verifying that no database transaction or JDBC connection is held open while {@link OutboxMessageSender#send} performs
 * synchronous broker I/O (GitHub issue #153).
 */
@SpringBootTest(
    classes = {PublishingNoConnectionHeldDuringSendIT.TestConfig.class},
    properties = {
        "spring.docker.compose.enabled=true",
        "spring.docker.compose.skip.in-tests=false",
        "scs-outbox.publishing.batch-size=10",
        "scs-outbox.publishing.after-commit=false",
        "app.scheduling.enable=false",
    })
@DirtiesContext(classMode = ClassMode.AFTER_CLASS)
class PublishingNoConnectionHeldDuringSendIT {

  @Autowired
  private HikariDataSource primaryDataSource;

  @Autowired
  private StreamBridge streamBridge;

  @Autowired
  private TransactionTemplate transactionTemplate;

  @Autowired
  private JdbcTemplate jdbcTemplate;

  @Autowired
  private OutboxPublishingTask outboxPublishingTask;

  @Autowired
  @Qualifier(OutboxAutoConfiguration.PUBLISHING_OUTBOX_MESSAGE_REPOSITORY_BEAN_NAME)
  private OutboxMessageRepository publishingRepository;

  @Autowired
  private SendGate sendGate;

  @MockitoBean
  private Consumer<String> myConsumer;

  @Test
  void should_not_hold_jdbc_connection_or_transaction_during_broker_send() throws Exception {
    this.jdbcTemplate.execute("DELETE FROM SCS_OUTBOX");
    this.transactionTemplate.executeWithoutResult(status -> this.streamBridge.send("output", "test-no-conn-held"));

    this.sendGate.reset();
    final CompletableFuture<OutboxPublishingTaskReport> publishingFuture =
        CompletableFuture.supplyAsync(() -> this.outboxPublishingTask.run());

    try {
      assertThat(this.sendGate.awaitSendStarted(10, TimeUnit.SECONDS))
          .describedAs("OutboxMessageSender.send should be invoked")
          .isTrue();

      assertThat(this.sendGate.wasTransactionActiveDuringSend())
          .describedAs("No Spring transaction should be active during broker send")
          .isFalse();

      assertThat(this.primaryDataSource.getHikariPoolMXBean().getActiveConnections())
          .describedAs("No JDBC connection should be leased from the pool while broker send is blocked")
          .isZero();

      // With maximumPoolSize=1, a concurrent business transaction would block/timeout if the publisher held a connection.
      final Integer probeResult = this.transactionTemplate.execute(
          status -> this.jdbcTemplate.queryForObject("SELECT 1", Integer.class));
      assertThat(probeResult).isEqualTo(1);
    } finally {
      this.sendGate.allowSendToFinish();
    }

    final OutboxPublishingTaskReport report = publishingFuture.get(15, TimeUnit.SECONDS);
    assertThat(report.getNumOfPublishedMessages()).isEqualTo(1);
    assertThat(this.publishingRepository.count()).isZero();

    await()
        .atMost(10, TimeUnit.SECONDS)
        .untilAsserted(() -> verify(this.myConsumer).accept("test-no-conn-held"));
  }

  static class SendGate {

    private volatile CountDownLatch sendStarted = new CountDownLatch(1);

    private volatile CountDownLatch allowFinish = new CountDownLatch(1);

    private final AtomicBoolean txActiveDuringSend = new AtomicBoolean(true);

    void reset() {
      this.sendStarted = new CountDownLatch(1);
      this.allowFinish = new CountDownLatch(1);
      this.txActiveDuringSend.set(true);
    }

    void beforeSend() {
      this.txActiveDuringSend.set(TransactionSynchronizationManager.isActualTransactionActive());
      this.sendStarted.countDown();
      try {
        this.allowFinish.await(15, TimeUnit.SECONDS);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException("Interrupted while waiting in SendGate", e);
      }
    }

    boolean awaitSendStarted(final long timeout, final TimeUnit unit) throws InterruptedException {
      return this.sendStarted.await(timeout, unit);
    }

    void allowSendToFinish() {
      this.allowFinish.countDown();
    }

    boolean wasTransactionActiveDuringSend() {
      return this.txActiveDuringSend.get();
    }
  }

  @Configuration
  @EnableAutoConfiguration
  @EnableTransactionManagement
  @Slf4j
  static class TestConfig {

    @Bean
    public Consumer<String> myConsumer() {
      return value -> log.info("Message received: {}", value);
    }

    @Bean
    public SendGate sendGate() {
      return new SendGate();
    }

    @Bean
    public static BeanPostProcessor blockingOutboxMessageSenderPostProcessor(final SendGate sendGate) {
      return new BeanPostProcessor() {
        @Override
        public Object postProcessAfterInitialization(final Object bean, final String beanName) throws BeansException {
          if (bean instanceof OutboxMessageSender delegate) {
            return (OutboxMessageSender) (final OutboxMessage message) -> {
              sendGate.beforeSend();
              return delegate.send(message);
            };
          }
          return bean;
        }
      };
    }

    @Bean
    @Primary
    public HikariDataSource dataSource(final JdbcConnectionDetails connectionDetails) {
      final HikariDataSource dataSource = new HikariDataSource();
      dataSource.setJdbcUrl(connectionDetails.getJdbcUrl());
      dataSource.setUsername(connectionDetails.getUsername());
      dataSource.setPassword(connectionDetails.getPassword());
      dataSource.setPoolName("SingleConnPrimaryPool");
      dataSource.setMaximumPoolSize(1);
      dataSource.setConnectionTimeout(2000);
      return dataSource;
    }
  }
}
