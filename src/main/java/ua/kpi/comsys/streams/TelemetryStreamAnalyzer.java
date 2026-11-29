package ua.kpi.comsys.streams;

import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

public class TelemetryStreamAnalyzer {

    public Optional<SensorMetric> findFirstAnomaly(Stream<SensorMetric> stream,
                                                   String targetDeviceId,
                                                   double criticalThreshold) {
        requireNonNull(stream, "stream");
        requireNonNull(targetDeviceId, "targetDeviceId");

        return stream
                .filter(metric -> targetDeviceId.equals(metric.deviceId()))
                .filter(metric -> metric.value() > criticalThreshold)
                .findFirst();
    }

    private static void requireNonNull(Object value, String name) {
        if (value == null) {
            throw new IllegalArgumentException(name + " cannot be null");
        }
    }

    public List<SensorMetric> streamActiveMetrics(Stream<SensorMetric> stream,
                                                  double normalThreshold,
                                                  int maxCount) {
        requireNonNull(stream, "stream");
        if (maxCount <= 0) {
            throw new IllegalArgumentException("maxCount must be greater than 0");
        }

        return stream
                .dropWhile(metric -> metric.value() <= normalThreshold)
                .limit(maxCount)
                .toList();
    }
}