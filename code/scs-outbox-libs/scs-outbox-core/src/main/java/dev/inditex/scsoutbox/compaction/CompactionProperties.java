package dev.inditex.scsoutbox.compaction;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import dev.inditex.scsoutbox.config.BindingMatcher;

import lombok.Getter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.cloud.context.config.annotation.RefreshScope;

/**
 * Configuration properties for database-native outbox message compaction.
 */
@Getter
@ConfigurationProperties("scs-outbox.publishing.compaction")
@RefreshScope
public class CompactionProperties {

  private final boolean enabled;

  private final List<BindingMatcher> inclusions = new ArrayList<>();

  private final List<BindingMatcher> exclusions = new ArrayList<>();

  @ConstructorBinding
  public CompactionProperties(final Boolean enabled, final List<String> inclusions, final List<String> exclusions) {
    this.enabled = Objects.requireNonNullElse(enabled, false);
    if (inclusions != null) {
      inclusions.stream().map(BindingMatcher::new).forEach(this.inclusions::add);
    }
    if (exclusions != null) {
      exclusions.stream().map(BindingMatcher::new).forEach(this.exclusions::add);
    }
    this.validateNoExactConflicts();
  }

  /**
   * Determines whether compaction applies to the given destination according to the configured inclusions and exclusions.
   *
   * <p>Evaluation rules (in order): <ol> <li>If both {@code inclusions} and {@code exclusions} are empty, compaction applies to all
   * destinations.</li> <li>If {@code inclusions} is empty, compaction applies unless the destination matches any entry in
   * {@code exclusions}.</li> <li>Otherwise, compaction applies only if the destination matches at least one entry in {@code inclusions} AND
   * does not match any entry in {@code exclusions}. <strong>Exclusions always take precedence.</strong></li> </ol>
   *
   * @param destination the destination name to evaluate
   * @return {@code true} if the destination is eligible for compaction, {@code false} otherwise
   */
  public boolean matches(final String destination) {
    if (this.inclusions.isEmpty() && this.exclusions.isEmpty()) {
      return true;
    } else if (this.inclusions.isEmpty()) {
      return this.exclusions.stream().noneMatch(m -> m.matches(destination));
    }
    return this.inclusions.stream().anyMatch(m -> m.matches(destination))
        && this.exclusions.stream().noneMatch(m -> m.matches(destination));
  }

  private void validateNoExactConflicts() {
    final List<String> exactInclusions = this.inclusions.stream()
        .filter(m -> !m.isRegex())
        .map(BindingMatcher::getRawValue)
        .toList();
    final List<String> exactExclusions = this.exclusions.stream()
        .filter(m -> !m.isRegex())
        .map(BindingMatcher::getRawValue)
        .toList();
    final boolean hasConflict = exactInclusions.stream().anyMatch(exactExclusions::contains);
    if (hasConflict) {
      throw new IllegalArgumentException(
          "Compaction inclusion list cannot contain any element of exclusion list. Inclusions: "
              + this.inclusions + " Exclusions: " + this.exclusions);
    }
  }
}
