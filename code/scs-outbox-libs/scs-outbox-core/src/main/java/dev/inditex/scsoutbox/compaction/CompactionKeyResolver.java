package dev.inditex.scsoutbox.compaction;

import dev.inditex.scsoutbox.OutboxMessage;

import lombok.RequiredArgsConstructor;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

/**
 * Resolves the compaction key for a captured {@link OutboxMessage} by applying {@link CompactionFilter} and {@link CompactionKeyExtractor}.
 */
@RequiredArgsConstructor
@NullMarked
public class CompactionKeyResolver {

  private final CompactionFilter compactionFilter;

  private final CompactionKeyExtractor compactionKeyExtractor;

  /**
   * Resolves the compaction key for the given message, or {@code null} if the message is not eligible for compaction or has no key.
   *
   * @param message the captured outbox message
   * @return the compaction key, or {@code null} when the message should not be compacted
   */
  public @Nullable String resolve(final OutboxMessage message) {
    if (!this.compactionFilter.shouldCompact(message)) {
      return null;
    }
    return this.compactionKeyExtractor.extractKey(message).orElse(null);
  }
}
