package com.cdc.poc.model;

import java.math.BigDecimal;

public record CreateRunRequest(
        int size,
        int batchSize,
        long batchTimeoutIntervalMs,
        BigDecimal messageSizeInKb
) {
}
