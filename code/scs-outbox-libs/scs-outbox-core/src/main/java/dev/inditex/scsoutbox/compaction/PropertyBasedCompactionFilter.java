package dev.inditex.scsoutbox.compaction;

import dev.inditex.scsoutbox.OutboxMessage;

import lombok.RequiredArgsConstructor;
import org.jspecify.annotations.NullMarked;

/**
 * Default {@link CompactionFilter} backed by {@link CompactionProperties} destination inclusion and exclusion matchers.
 */
@RequiredArgsConstructor
@NullMarked
public class PropertyBasedCompactionFilter implements CompactionFilter {

  private final CompactionProperties compactionProperties;

  @Override
  public boolean shouldCompact(final OutboxMessage message) {
    return this.compactionProperties.matches(message.getDestination());
  }
}
