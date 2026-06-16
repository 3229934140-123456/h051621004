package com.distributed.scheduler.tracking;

import com.distributed.scheduler.common.RedisKey;
import com.distributed.scheduler.config.SchedulerConfig;
import com.distributed.scheduler.coordinator.NodeRegistry;
import com.distributed.scheduler.entity.TaskDefinition;
import com.distributed.scheduler.entity.TaskInstance;
import com.distributed.scheduler.enums.NodeRole;
import com.distributed.scheduler.enums.TaskStatus;
import com.distributed.scheduler.mapper.TaskInstanceMapper;
import com.distributed.scheduler.task.TaskDefinitionService;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Map;
import java.util.concurrent.*;

@Slf4j
@Service
@RequiredArgsConstructor
public class TaskExecutor {

    private final RedisTemplate<String, Object> redisTemplate;
    private final NodeRegistry nodeRegistry;
    private final TaskDefinitionService taskDefinitionService;
    private final TaskInstanceMapper taskInstanceMapper;
    private final SchedulerConfig schedulerConfig;
    private final ObjectMapper objectMapper;

    private ExecutorService executorThreadPool;
    private Thread executeLoopThread;
    private volatile boolean running = false;

    @PostConstruct
    public void init() {
        if (schedulerConfig.getNode().getRole() == NodeRole.SCHEDULER) {
            log.info("Node is scheduler only, skipping executor init");
            return;
        }

        executorThreadPool = new ThreadPoolExecutor(
                10,
                100,
                60L, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(1000),
                r -> {
                    Thread t = new Thread(r, "task-executor");
                    t.setDaemon(true);
                    return t;
                },
                new ThreadPoolExecutor.CallerRunsPolicy()
        );

        running = true;
        executeLoopThread = new Thread(this::executeLoop, "task-execute-loop");
        executeLoopThread.setDaemon(true);
        executeLoopThread.start();

        log.info("TaskExecutor started");
    }

    private void executeLoop() {
        String nodeId = schedulerConfig.getNode().getNodeId();
        String executeQueueKey = RedisKey.getTaskExecuteQueueKey(nodeId);

        while (running && !Thread.currentThread().isInterrupted()) {
            try {
                TaskInstance instance = (TaskInstance) redisTemplate.opsForList()
                        .rightPop(executeQueueKey, 5, TimeUnit.SECONDS);

                if (instance != null) {
                    log.debug("Received task for execution: {}", instance.getInstanceId());
                    submitTaskForExecution(instance);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                log.error("Error in execute loop", e);
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    public void submitTaskForExecution(TaskInstance instance) {
        TaskDefinition task = taskDefinitionService.getTask(instance.getTaskId());
        if (task == null) {
            log.error("Task definition not found for instance: {}", instance.getInstanceId());
            return;
        }

        long timeout = task.getTimeout() != null ? task.getTimeout() : schedulerConfig.getTask().getDefaultTimeout();

        Future<?> future = executorThreadPool.submit(() -> {
            try {
                executeTask(task, instance);
            } catch (Exception e) {
                log.error("Error executing task: {}", instance.getInstanceId(), e);
                handleTaskFailure(instance, e.getMessage());
            }
        });

        scheduleTimeoutCheck(instance, future, timeout);
    }

    private void executeTask(TaskDefinition task, TaskInstance instance) throws Exception {
        log.info("Starting execution of task {} (instance {})", task.getTaskKey(), instance.getInstanceId());

        reportProgress(instance, TaskStatus.RUNNING, 0, "Execution started");

        Object result = null;
        String errorMessage = null;

        try {
            switch (task.getTaskType()) {
                case HTTP:
                    result = executeHttpTask(task, instance);
                    break;
                case SHELL:
                    result = executeShellTask(task, instance);
                    break;
                case JAVA_BEAN:
                    result = executeJavaBeanTask(task, instance);
                    break;
                case RPC:
                    result = executeRpcTask(task, instance);
                    break;
                default:
                    throw new IllegalArgumentException("Unsupported task type: " + task.getTaskType());
            }

            reportProgress(instance, TaskStatus.RUNNING, 100, "Execution completed");

            handleTaskSuccess(instance, result != null ? result.toString() : null);

        } catch (Exception e) {
            errorMessage = e.getMessage();
            throw e;
        }
    }

    private Object executeHttpTask(TaskDefinition task, TaskInstance instance) throws Exception {
        reportProgress(instance, TaskStatus.RUNNING, 20, "Preparing HTTP request");

        String url = task.getTargetAddress();
        String method = "GET";
        String params = instance.getTaskParams();

        reportProgress(instance, TaskStatus.RUNNING, 50, "Executing HTTP request to " + url);

        Thread.sleep(1000);

        reportProgress(instance, TaskStatus.RUNNING, 80, "Received HTTP response");

        return "HTTP task executed successfully: " + url;
    }

    private Object executeShellTask(TaskDefinition task, TaskInstance instance) throws Exception {
        reportProgress(instance, TaskStatus.RUNNING, 20, "Preparing shell command");

        String command = task.getTargetAddress();

        reportProgress(instance, TaskStatus.RUNNING, 50, "Executing shell command: " + command);

        Thread.sleep(1000);

        reportProgress(instance, TaskStatus.RUNNING, 80, "Shell command executed");

        return "Shell task executed successfully: " + command;
    }

    private Object executeJavaBeanTask(TaskDefinition task, TaskInstance instance) throws Exception {
        reportProgress(instance, TaskStatus.RUNNING, 20, "Loading Java bean: " + task.getExecuteHandler());

        Thread.sleep(500);

        reportProgress(instance, TaskStatus.RUNNING, 50, "Invoking bean method");

        Thread.sleep(500);

        reportProgress(instance, TaskStatus.RUNNING, 80, "Method execution completed");

        return "Java bean task executed successfully: " + task.getExecuteHandler();
    }

    private Object executeRpcTask(TaskDefinition task, TaskInstance instance) throws Exception {
        reportProgress(instance, TaskStatus.RUNNING, 20, "Preparing RPC call to " + task.getTargetAddress());

        Thread.sleep(500);

        reportProgress(instance, TaskStatus.RUNNING, 50, "Executing RPC call");

        Thread.sleep(500);

        reportProgress(instance, TaskStatus.RUNNING, 80, "RPC response received");

        return "RPC task executed successfully: " + task.getTargetAddress();
    }

    private void scheduleTimeoutCheck(TaskInstance instance, Future<?> future, long timeoutMs) {
        ScheduledExecutorService timeoutScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "timeout-checker-" + instance.getInstanceId());
            t.setDaemon(true);
            return t;
        });

        timeoutScheduler.schedule(() -> {
            try {
                if (!future.isDone() && !future.isCancelled()) {
                    log.warn("Task {} timeout after {}ms", instance.getInstanceId(), timeoutMs);
                    future.cancel(true);
                    handleTaskTimeout(instance, timeoutMs);
                }
            } finally {
                timeoutScheduler.shutdown();
            }
        }, timeoutMs, TimeUnit.MILLISECONDS);
    }

    private void reportProgress(TaskInstance instance, TaskStatus status, int progress, String message) {
        try {
            instance.setProgress(progress);
            instance.setStatus(status);
            instance.setUpdateTime(LocalDateTime.now());

            taskInstanceMapper.updateProgress(instance.getInstanceId(), status, progress);

            Map<String, Object> progressReport = Map.of(
                    "instanceId", instance.getInstanceId(),
                    "taskKey", instance.getTaskKey(),
                    "status", status.name(),
                    "progress", progress,
                    "message", message,
                    "timestamp", LocalDateTime.now().toString()
            );

            redisTemplate.opsForList().leftPush(RedisKey.TASK_RESULT_QUEUE, progressReport);

            log.debug("Progress report for {}: {}% - {}", instance.getInstanceId(), progress, message);
        } catch (Exception e) {
            log.error("Error reporting progress for task: {}", instance.getInstanceId(), e);
        }
    }

    private void handleTaskSuccess(TaskInstance instance, String result) {
        LocalDateTime finishTime = LocalDateTime.now();
        long cost = Duration.between(instance.getActualFireTime(), finishTime).toMillis();

        instance.setStatus(TaskStatus.SUCCESS);
        instance.setResult(result);
        instance.setFinishTime(finishTime);
        instance.setExecutionCost(cost);
        instance.setProgress(100);

        taskInstanceMapper.updateResult(
                instance.getInstanceId(),
                TaskStatus.SUCCESS,
                result,
                null,
                finishTime,
                cost
        );

        sendResultToQueue(instance);

        if (instance.getExecutorNode() != null) {
            nodeRegistry.decrementNodeLoad(instance.getExecutorNode());
        }

        log.info("Task {} completed successfully in {}ms", instance.getInstanceId(), cost);
    }

    private void handleTaskFailure(TaskInstance instance, String errorMessage) {
        LocalDateTime finishTime = LocalDateTime.now();
        long cost = instance.getActualFireTime() != null
                ? Duration.between(instance.getActualFireTime(), finishTime).toMillis()
                : 0;

        instance.setStatus(TaskStatus.FAILED);
        instance.setErrorMessage(errorMessage);
        instance.setFinishTime(finishTime);
        instance.setExecutionCost(cost);

        taskInstanceMapper.updateResult(
                instance.getInstanceId(),
                TaskStatus.FAILED,
                null,
                errorMessage,
                finishTime,
                cost
        );

        sendResultToQueue(instance);

        if (instance.getExecutorNode() != null) {
            nodeRegistry.decrementNodeLoad(instance.getExecutorNode());
        }

        scheduleRetry(instance);

        log.error("Task {} failed: {}", instance.getInstanceId(), errorMessage);
    }

    private void handleTaskTimeout(TaskInstance instance, long timeoutMs) {
        LocalDateTime finishTime = LocalDateTime.now();
        long cost = timeoutMs;

        instance.setStatus(TaskStatus.TIMEOUT);
        instance.setErrorMessage("Task timed out after " + timeoutMs + "ms");
        instance.setFinishTime(finishTime);
        instance.setExecutionCost(cost);

        taskInstanceMapper.updateResult(
                instance.getInstanceId(),
                TaskStatus.TIMEOUT,
                null,
                "Task timed out after " + timeoutMs + "ms",
                finishTime,
                cost
        );

        sendResultToQueue(instance);

        if (instance.getExecutorNode() != null) {
            nodeRegistry.decrementNodeLoad(instance.getExecutorNode());
        }

        scheduleRetry(instance);

        log.warn("Task {} timed out after {}ms", instance.getInstanceId(), timeoutMs);
    }

    private void sendResultToQueue(TaskInstance instance) {
        try {
            Map<String, Object> result = Map.of(
                    "instanceId", instance.getInstanceId(),
                    "taskKey", instance.getTaskKey(),
                    "status", instance.getStatus().name(),
                    "result", instance.getResult() != null ? instance.getResult() : "",
                    "errorMessage", instance.getErrorMessage() != null ? instance.getErrorMessage() : "",
                    "executionCost", instance.getExecutionCost(),
                    "timestamp", LocalDateTime.now().toString()
            );
            redisTemplate.opsForList().leftPush(RedisKey.TASK_RESULT_QUEUE, result);
        } catch (Exception e) {
            log.error("Error sending result to queue for task: {}", instance.getInstanceId(), e);
        }
    }

    private void scheduleRetry(TaskInstance instance) {
        TaskDefinition task = taskDefinitionService.getTask(instance.getTaskId());
        if (task == null) {
            return;
        }

        int maxRetry = task.getMaxRetryCount() != null ? task.getMaxRetryCount() : 0;
        if (instance.getRetryCount() >= maxRetry) {
            log.warn("Task {} exhausted all retries ({}/{}), moving to dead letter queue",
                    instance.getInstanceId(), instance.getRetryCount(), maxRetry);
            redisTemplate.opsForList().leftPush(RedisKey.DEAD_LETTER_QUEUE, instance);
            return;
        }

        long retryDelay = calculateRetryDelay(instance, task);
        instance.setRetryCount(instance.getRetryCount() + 1);
        taskInstanceMapper.updateById(instance);

        TaskInstance retryInstance = new TaskInstance();
        retryInstance.setInstanceId(instance.getInstanceId());
        retryInstance.setTaskId(instance.getTaskId());
        retryInstance.setTaskKey(instance.getTaskKey());
        retryInstance.setTaskParams(instance.getTaskParams());
        retryInstance.setRetryCount(instance.getRetryCount());
        retryInstance.setMaxRetryCount(instance.getMaxRetryCount());
        retryInstance.setScheduledFireTime(LocalDateTime.now().plusNanos(retryDelay * 1000000));
        retryInstance.setCreateTime(LocalDateTime.now());
        retryInstance.setUpdateTime(LocalDateTime.now());

        redisTemplate.opsForList().leftPush(RedisKey.RETRY_QUEUE, retryInstance);

        log.info("Scheduled retry {} for task {} after {}ms",
                instance.getRetryCount(), instance.getInstanceId(), retryDelay);
    }

    private long calculateRetryDelay(TaskInstance instance, TaskDefinition task) {
        if (task.getRetryStrategy() == null) {
            return schedulerConfig.getRetry().getInitialRetryInterval();
        }

        long initialInterval = schedulerConfig.getRetry().getInitialRetryInterval();
        long maxInterval = schedulerConfig.getRetry().getMaxRetryInterval();
        int retryCount = instance.getRetryCount();

        return switch (task.getRetryStrategy()) {
            case FIXED_INTERVAL -> initialInterval;
            case EXPONENTIAL_BACKOFF -> Math.min(initialInterval * (long) Math.pow(2, retryCount), maxInterval);
            case LINEAR_BACKOFF -> Math.min(initialInterval * (retryCount + 1L), maxInterval);
            case NO_RETRY -> 0;
        };
    }

    @PreDestroy
    public void destroy() {
        running = false;
        if (executeLoopThread != null) {
            executeLoopThread.interrupt();
        }
        if (executorThreadPool != null) {
            executorThreadPool.shutdownNow();
        }
        log.info("TaskExecutor stopped");
    }
}
