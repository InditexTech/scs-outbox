package dev.inditex.scsoutbox;

import java.time.Instant;
import java.util.UUID;

import dev.inditex.scsoutbox.compaction.CompactionKeyResolver;

import io.micrometer.core.annotation.Timed;
import org.jspecify.annotations.Nullable;
import org.springframework.messaging.Message;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

public class MessageCaptureTxService {

  private final OutboxMessageRepository repository;

  private final OutboxServiceProperties outboxServiceProperties;

  private final @Nullable CompactionKeyResolver compactionKeyResolver;

  public MessageCaptureTxService(
      final OutboxMessageRepository repository,
      final OutboxServiceProperties outboxServiceProperties) {
    this(repository, outboxServiceProperties, null);
  }

  public MessageCaptureTxService(
      final OutboxMessageRepository repository,
      final OutboxServiceProperties outboxServiceProperties,
      final @Nullable CompactionKeyResolver compactionKeyResolver) {
    this.repository = repository;
    this.outboxServiceProperties = outboxServiceProperties;
    this.compactionKeyResolver = compactionKeyResolver;
  }

  @Timed("outbox.capture.time")
  @Transactional(propagation = Propagation.MANDATORY)
  public void capture(final String bindingName, final Message<?> msg) {
    OutboxMessage message = OutboxMessage.builder()
        .id(UUID.randomUUID())
        .capturedAt(Instant.now())
        .destination(this.outboxServiceProperties.getDestination(bindingName))
        .bindingName(bindingName)
        .headers(msg.getHeaders())
        .payload(msg.getPayload())
        .build();
    if (this.compactionKeyResolver != null) {
      final String compactionKey = this.compactionKeyResolver.resolve(message);
      if (compactionKey != null) {
        message = message.toBuilder().compactionKey(compactionKey).build();
      }
    }
    this.repository.save(message);
  }
}
