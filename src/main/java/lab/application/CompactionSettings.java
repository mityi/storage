package lab.application;

import java.util.Map;
import lab.CompactionConfig;

public final class CompactionSettings {
    private CompactionSettings() {}

    public static CompactionConfig from(Map<String, String> env) {
        var config = CompactionConfig.newBuilder()
                .setIntervalMs(Long.parseLong(env.getOrDefault("MINIDB_COMPACT_INTERVAL_MS", "30000")))
                .setMinObsoleteRatio(Double.parseDouble(env.getOrDefault("MINIDB_COMPACT_RATIO", "0.5")))
                .setMaxBatches(Integer.parseInt(env.getOrDefault("MINIDB_COMPACT_MAX_BATCHES", "4")))
                .build();
        validate(config);
        return config;
    }

    static void validate(CompactionConfig config) {
        double ratio = config.getMinObsoleteRatio();
        if (config.getIntervalMs() < 1 || config.getMaxBatches() < 1 || !(ratio > 0 && ratio <= 1))
            throw new IllegalArgumentException("Positive interval and batch count required, ratio in (0, 1]");
    }
}
