package com.distributed.scheduler.tracking;

import com.distributed.scheduler.common.RedisKey;
import com.distributed.scheduler.config.SchedulerConfig;
import com.distributed.scheduler.coordinator.LeaderElection;
import com.distributed.scheduler.entity.TaskInstance;
import com.distributed.scheduler.enums.TaskStatus;
import com.distributed.scheduler.mapper.TaskInstanceMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import jakarta.annotation.PostConstruct;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

@Slf4j
@Service
@RequiredArgsConstructor
public class TaskTracker {

    private final RedisTemplate<String, Object> redisTemplate;
    private final TaskInstanceMapper taskInstanceMapper;
    private final LeaderElection leaderElection;
    private final SchedulerConfig schedulerConfig;

    private ExecutorService resultProcessorPool;
    private volatile boolean running = false;

    @PostConstruct
    public void init() {
        resultProcessorPool = Executors.newFixedThreadPool(2, r -> {
            Thread t = new Thread(r, "result-processor");
            t.setDaemon(true);
            return t;
        });

        running = true;
        for (int i = 0; i < 2; i++) {
            resultProcessorPool.submit(this::processResultQueue);
        }

        log.info("TaskTracker started");
    }

    private void processResultQueue() {
        while (running && !Thread.currentThread().isInterrupted()) {
            try {
                Map<String, Object> result = (Map<String, Object>) redisTemplate.opsForList()
                        .rightPop(RedisKey.TASK_RESULT_QUEUE, 5, TimeUnit.SECONDS);

                if (result != null) {
                    processResult(result);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                log.error("Error processing result queue", e);
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    private void processResult(Map<String, Object> result) {
        try {
            String instanceId = (String) result.get("instanceId");
            String statusStr = (String) result.get("status");
            TaskStatus status = TaskStatus.valueOf(statusStr);

            if (result.containsKey("progress")) {
                Integer progress = (Integer) result.get("progress");
                if (progress != null) {
                    taskInstanceMapper.updateProgress(instanceId, status, progress);
                    log.debug("Updated progress for task {}: {}%", instanceId, progress);
                }
            } else {
                String resultData = (String) result.get("result");
                String errorMessage = (String) result.get("errorMessage");
                Long executionCost = result.get("executionCost") != null
                        ? ((Number) result.get("executionCost")).longValue()
                        : null;
                LocalDateTime finishTime = LocalDateTime.now();

                taskInstanceMapper.updateResult(
                        instanceId,
                        status,
                        resultData,
                        errorMessage,
                        finishTime,
                        executionCost
                );

                log.info("Task {} completed with status: {}, cost: {}ms",
                        instanceId, status, executionCost);
            }
        } catch (Exception e) {
            log.error("Error processing task result", e);
        }
    }

    @Scheduled(fixedDelay = 30000)
    public void checkTimeoutTasks() {
        if (!leaderElection.isLeader()) {
            return;
        }

        try {
            long timeoutThreshold = schedulerConfig.getTask().getDefaultTimeout();
            LocalDateTime timeoutTime = LocalDateTime.now().minusNanos(timeoutThreshold * 1000000);

            List<TaskInstance> timeoutInstances = taskInstanceMapper.findTimeoutInstances(timeoutTime);

            for (TaskInstance instance : timeoutInstances) {
                log.warn("Detected timeout task: {} (running since {})",
                        instance.getInstanceId(), instance.getActualFireTime());

                instance.setStatus(TaskStatus.TIMEOUT);
                instance.setErrorMessage("Task execution timed out");
                instance.setFinishTime(LocalDateTime.now());
                taskInstanceMapper.updateById(instance);
            }

            if (!timeoutInstances.isEmpty()) {
                log.info("Marked {} tasks as timeout", timeoutInstances.size());
            }
        } catch (Exception e) {
            log.error("Error checking timeout tasks", e);
        }
    }

    @Scheduled(fixedDelay = 60000)
    public void processRetryableTasks() {
        if (!leaderElection.isLeader()) {
            return;
        }

        try {
            List<TaskInstance> retryableInstances = taskInstanceMapper.findRetryableInstances();

            for (TaskInstance instance : retryableInstances) {
                log.info("Processing retry for task: {} (attempt {}/{})",
                        instance.getInstanceId(),
                        instance.getRetryCount() + 1,
                        instance.getMaxRetryCount());

                TaskInstance retryInstance = new TaskInstance();
                retryInstance.setInstanceId(instance.getInstanceId());
                retryInstance.setTaskId(instance.getTaskId());
                retryInstance.setTaskKey(instance.getTaskKey());
                retryInstance.setTaskParams(instance.getTaskParams());
                retryInstance.setRetryCount(instance.getRetryCount() + 1);
                retryInstance.setMaxRetryCount(instance.getMaxRetryCount());
                retryInstance.setScheduledFireTime(LocalDateTime.now());
                retryInstance.setCreateTime(LocalDateTime.now());
                retryInstance.setUpdateTime(LocalDateTime.now());
                retryInstance.setStatus(TaskStatus.PENDING);

                redisTemplate.opsForList().leftPush(RedisKey.TASK_DISPATCH_QUEUE, retryInstance);

                instance.setRetryCount(instance.getRetryCount() + 1);
                taskInstanceMapper.updateById(instance);
            }

            if (!retryableInstances.isEmpty()) {
                log.info("Scheduled {} tasks for retry", retryableInstances.size());
            }
        } catch (Exception e) {
            log.error("Error processing retryable tasks", e);
        }
    }

    public TaskInstance getTaskInstance(String instanceId) {
        return taskInstanceMapper.findByInstanceId(instanceId);
    }

    public List<TaskInstance> getTaskInstances(Long taskId, int limit) {
        return taskInstanceMapper.findRecentInstances(taskId, limit);
    }

    public void stop() {
        running = false;
        if (resultProcessorPool != null) {
            resultProcessorPool.shutdownNow();
        }
        log.info("TaskTracker stopped");
    }
}
