package dev.inditex.scsoutbox.compaction;

import dev.inditex.scsoutbox.OutboxMessage;

import org.jspecify.annotations.NullMarked;

/**
 * Strategy interface that determines whether a captured {@link OutboxMessage} is eligible for compaction.
 *
 * <p>Returning {@code false} stores the message with a {@code null} compaction key so it is never compacted and is always published in
 * order.
 */
@FunctionalInterface
@NullMarked
public interface CompactionFilter {

  /**
   * Evaluates whether the given message should participate in compaction.
   *
   * @param message the captured outbox message
   * @return {@code true} if the message is eligible for compaction, {@code false} otherwise
   */
  boolean shouldCompact(OutboxMessage message);

}
