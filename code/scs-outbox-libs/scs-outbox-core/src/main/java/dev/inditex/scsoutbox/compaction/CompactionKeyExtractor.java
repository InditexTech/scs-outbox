package dev.inditex.scsoutbox.compaction;

import java.util.Optional;

import dev.inditex.scsoutbox.OutboxMessage;

import org.jspecify.annotations.NullMarked;

/**
 * Strategy interface that extracts the compaction key for an eligible {@link OutboxMessage}.
 *
 * <p>Compaction groups are partitioned by {@code (destination, compactionKey)} at the data-store layer, so keys returned by this extractor
 * are scoped to the message's destination. Returning {@link Optional#empty()} indicates that the message has no compaction key and must not
 * be compacted.
 */
@FunctionalInterface
@NullMarked
public interface CompactionKeyExtractor {

  /**
   * Extracts the compaction key for the given outbox message.
   *
   * @param message the captured outbox message
   * @return the compaction key, or {@link Optional#empty()} if the message should not be compacted
   */
  Optional<String> extractKey(OutboxMessage message);

}
