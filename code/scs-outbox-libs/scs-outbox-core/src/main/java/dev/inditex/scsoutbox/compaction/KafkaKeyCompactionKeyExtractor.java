package dev.inditex.scsoutbox.compaction;

import java.util.Base64;
import java.util.Optional;

import dev.inditex.scsoutbox.OutboxMessage;

import org.jspecify.annotations.NullMarked;
import org.springframework.kafka.support.KafkaHeaders;

/**
 * Default {@link CompactionKeyExtractor} that reads the Kafka message key ({@link KafkaHeaders#KEY}).
 *
 * <p>Messages without a Kafka key ({@code null} or absent header) return {@link Optional#empty()} so they are never compacted. {@code
 * byte[]} keys are deterministically Base64-encoded; all other key types are converted via {@link String#valueOf(Object)}.
 */
@NullMarked
public class KafkaKeyCompactionKeyExtractor implements CompactionKeyExtractor {

  @Override
  public Optional<String> extractKey(final OutboxMessage message) {
    final Object rawKey = message.getHeaders().get(KafkaHeaders.KEY);
    if (rawKey == null) {
      return Optional.empty();
    }
    if (rawKey instanceof byte[] bytes) {
      return Optional.of(Base64.getEncoder().encodeToString(bytes));
    }
    return Optional.of(String.valueOf(rawKey));
  }
}
