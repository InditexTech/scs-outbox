package dev.inditex.scsoutbox.publish;

import dev.inditex.scsoutbox.OutboxMessage;

import org.jspecify.annotations.NullMarked;

/**
 * Optional publish-time filter bean evaluated on pending messages fetched by {@link OutboxPublishingTask}.
 *
 * <p>Returning {@code true} keeps the message for publishing in the current cycle; returning {@code false} skips publishing it in the
 * current cycle without deleting it from the outbox.
 */
@FunctionalInterface
@NullMarked
public interface OutboxMessagePublishFilter {

  /**
   * Evaluates whether the given pending message should be published in the current cycle.
   *
   * @param message the pending outbox message
   * @return {@code true} to publish the message, {@code false} to skip it for now
   */
  boolean test(OutboxMessage message);

}
