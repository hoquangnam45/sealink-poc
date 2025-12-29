package com.cdc.poc;

import com.cdc.poc.client.GatewayClient;
import com.cdc.poc.model.CreateRunRequest;
import com.cdc.poc.model.SingleMessage;
import io.smallrye.mutiny.Uni;
import jakarta.inject.Inject;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.annotation.PreDestroy;
import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

@Path("/run")
@Slf4j
public class RunResource {
    @ConfigProperty(name = "app.thread-pool.send-message.core-size")
    Optional<Integer> numOfThreads;

    @Inject
    GatewayClient gatewayClient;

    private static final String CHARS = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";

    private volatile ScheduledExecutorService scheduledExecutorService;

    private ScheduledExecutorService getScheduledExecutorService() {
        if (scheduledExecutorService == null) {
            synchronized (this) {
                if (scheduledExecutorService == null) {
                    int corePoolSize = numOfThreads.orElse(10);
                    scheduledExecutorService = Executors.newScheduledThreadPool(corePoolSize);
                }
            }
        }
        return scheduledExecutorService;
    }

    @PreDestroy
    public void destroy() {
        if (scheduledExecutorService != null) {
            scheduledExecutorService.shutdown();
        }
    }

    @POST
    public Uni<UUID> runSendMessage(CreateRunRequest req) {
        UUID runId = UUID.randomUUID();
        int limitRunIndex = req.size() - 1;
        int batchSize = req.batchSize();
        if (req.batchTimeoutIntervalMs() > 0) {
            ScheduleControl scheduleControl = new ScheduleControl();
            Duration batchTimeoutInterval = Duration.ofMillis(req.batchTimeoutIntervalMs());
            Runnable scheduleSend = () -> {
                int nextStartBatchIndex = scheduleControl.getStartBatchIndex() + batchSize > limitRunIndex ? limitRunIndex + 1 : scheduleControl.getStartBatchIndex() + batchSize;
                Instant startBatchTimestamp = scheduleControl.getStartBatchTimestamp();
                Instant nextStartBatchTimestamp = startBatchTimestamp.plus(batchTimeoutInterval);
                List<SingleMessage> batch = generateBatch(runId, nextStartBatchIndex - scheduleControl.getStartBatchIndex(), UUID.randomUUID(), req.messageSizeInKb());
                gatewayClient.sendBatch(batch).subscribe().with(item -> {
                }, Throwable::printStackTrace);
                if (nextStartBatchIndex <= limitRunIndex) {
                    scheduleControl.setStartBatchIndex(nextStartBatchIndex);
                    scheduleControl.setStartBatchTimestamp(nextStartBatchTimestamp);
                    Duration waitTime = Duration.between(Instant.now(), nextStartBatchTimestamp);
                    if (waitTime.isNegative()) {
                        // NOTE: Late for execution, run immediately
                        getScheduledExecutorService().execute(scheduleControl.getScheduleSend());
                    } else {
                        getScheduledExecutorService().schedule(scheduleControl.getScheduleSend(), waitTime.toMillis(), TimeUnit.MILLISECONDS);
                    }
                }
            };
            scheduleControl.setScheduleSend(scheduleSend);
            scheduleControl.setStartBatchIndex(0);
            scheduleControl.setStartBatchTimestamp(Instant.now());
            getScheduledExecutorService().execute(scheduleControl.getScheduleSend());
        } else {
            getScheduledExecutorService().execute(() -> {
                for (int i = 0; i <= limitRunIndex; i += batchSize) {
                    int nextStartBatchIndex = i + batchSize > limitRunIndex ? limitRunIndex + 1 : i + batchSize;
                    List<SingleMessage> batch = generateBatch(runId, nextStartBatchIndex - i, UUID.randomUUID(), req.messageSizeInKb());
                    gatewayClient.sendBatch(batch).subscribe().with(item -> {
                    }, Throwable::printStackTrace);
                }
            });
        }
        return Uni.createFrom().item(runId);
    }

    private static List<SingleMessage> generateBatch(UUID runId, int batchSize, UUID batchId, BigDecimal sizeInKb) {
        List<SingleMessage> batch = new ArrayList<>(batchSize);
        for (int i = 0; i < batchSize; i++) {
            batch.add(generateMessage(runId, batchId, UUID.randomUUID(), sizeInKb));
        }
        return batch;
    }

    private static SingleMessage generateMessage(UUID runId, UUID batchId, UUID messageId, BigDecimal sizeInKb) {
        String payload = generateRandomStringWithSize(sizeInKb);
        return new SingleMessage(runId, batchId, messageId, payload, Instant.now(), sizeInKb);
    }

    private static String generateRandomStringWithSize(BigDecimal sizeInKb) {
        // 1. Convert KB to Bytes (1 KB = 1024 Bytes)
        // We use longValue() because array sizes must be integers.
        long sizeInBytes = sizeInKb.multiply(new BigDecimal("1024")).longValue();

        // Safety check for empty or negative sizes
        if (sizeInBytes <= 0) {
            return "";
        }

        // Safety check for Java Array limit (approx 2GB)
        if (sizeInBytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("String size exceeds Java heap/array limits.");
        }

        // FIX: Use char array for better performance on large strings
        char[] buffer = new char[(int) sizeInBytes];
        ThreadLocalRandom random = ThreadLocalRandom.current();

        // 3. Generate the string
        for (int i = 0; i < sizeInBytes; i++) {
            buffer[i] = CHARS.charAt(random.nextInt(CHARS.length()));
        }

        return new String(buffer);
    }

    @Getter
    @Setter
    private static final class ScheduleControl {
        private Runnable scheduleSend;
        private int startBatchIndex;
        private Instant startBatchTimestamp;
    }
}
