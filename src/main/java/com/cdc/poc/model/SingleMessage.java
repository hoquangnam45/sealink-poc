package com.cdc.poc.model;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record SingleMessage(UUID runId, UUID batchId, UUID messageId, String payload, Instant creationTimeStamp, BigDecimal payloadSizeInKb) {
}
