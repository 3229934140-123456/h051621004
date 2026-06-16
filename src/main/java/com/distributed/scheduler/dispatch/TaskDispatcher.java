package com.distributed.scheduler.dispatch;

import com.distributed.scheduler.common.RedisKey;
import com.distributed.scheduler.coordinator.LeaderElection;
import com.distributed.scheduler.coordinator.NodeRegistry;
import com.distributed.scheduler.config.SchedulerConfig;
import com.distributed.scheduler.entity.SchedulerNode;
import com.distributed.scheduler.entity.TaskDefinition;
import com.distributed.scheduler.entity.TaskInstance;
import com.distributed.scheduler.enums.NodeRole;
import com.distributed.scheduler.enums.TaskStatus;
import com.distributed.scheduler.mapper.TaskInstanceMapper;
import com.distributed.scheduler.task.TaskDefinitionService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import jakarta.annotation.PostConstruct;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Slf4j
@Service
@RequiredArgsConstructor
public class TaskDispatcher {

    private final RedisTemplate<String, Object> redisTemplate;
    private final NodeRegistry nodeRegistry;
    private final LeaderElection leaderElection;
    private final LoadBalanceStrategyFactory loadBalanceFactory;
    private final TaskDefinitionService taskDefinitionService;
    private final TaskInstanceMapper taskInstanceMapper;
    private final SchedulerConfig schedulerConfig;

    private ExecutorService dispatcherThreadPool;
    private volatile boolean running = false;

    @PostConstruct
    public void init() {
        if (schedulerConfig.getNode().getRole() == NodeRole.EXECUTOR) {
            log.info("Node is executor only, skipping dispatcher init");
            return;
        }

        dispatcherThreadPool = Executors.newFixedThreadPool(4, r -> {
            Thread t = new Thread(r, "task-dispatcher");
            t.setDaemon(true);
            return t;
        });

        running = true;
        for (int i = 0; i < 4; i++) {
            dispatcherThreadPool.submit(this::dispatchLoop);
        }

        log.info("TaskDispatcher started with 4 worker threads");
    }

    private void dispatchLoop() {
        while (running && !Thread.currentThread().isInterrupted()) {
            try {
                TaskInstance instance = (TaskInstance) redisTemplate.opsForList()
                        .rightPop(RedisKey.TASK_DISPATCH_QUEUE, 5, TimeUnit.SECONDS);

                if (instance != null) {
                    dispatchTask(instance);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                log.error("Error in dispatch loop", e);
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    public void dispatchTask(TaskInstance instance) {
        try {
            TaskDefinition task = taskDefinitionService.getTask(instance.getTaskId());
            if (task == null) {
                log.error("Task definition not found for instance: {}", instance.getInstanceId());
                markInstanceFailed(instance, "Task definition not found");
                return;
            }

            List<SchedulerNode> availableNodes = selectAvailableNodes(task);
            if (availableNodes.isEmpty()) {
                log.warn("No available executor nodes for task: {}", task.getTaskKey());
                redisTemplate.opsForList().leftPush(RedisKey.RETRY_QUEUE, instance);
                return;
            }

            com.distributed.scheduler.dispatch.LoadBalanceStrategy strategy =
                    loadBalanceFactory.getStrategy(task.getLoadBalanceStrategy());

            SchedulerNode selectedNode = strategy.select(availableNodes, task, instance);
            if (selectedNode == null) {
                log.error("Failed to select node for task: {}", task.getTaskKey());
                redisTemplate.opsForList().leftPush(RedisKey.RETRY_QUEUE, instance);
                return;
            }

            instance.setExecutorNode(selectedNode.getNodeId());
            instance.setStatus(TaskStatus.RUNNING);
            instance.setActualFireTime(LocalDateTime.now());
            taskInstanceMapper.updateById(instance);

            String executeQueueKey = RedisKey.getTaskExecuteQueueKey(selectedNode.getNodeId());
            redisTemplate.opsForList().leftPush(executeQueueKey, instance);

            nodeRegistry.incrementNodeLoad(selectedNode.getNodeId());

            log.info("Dispatched task {} (instance {}) to node {}",
                    task.getTaskKey(), instance.getInstanceId(), selectedNode.getNodeId());

        } catch (Exception e) {
            log.error("Error dispatching task instance: {}", instance.getInstanceId(), e);
            markInstanceFailed(instance, e.getMessage());
        }
    }

    private List<SchedulerNode> selectAvailableNodes(TaskDefinition task) {
        List<SchedulerNode> allExecutors = nodeRegistry.getExecutorNodes();

        String routerTag = task.getRouterTag();
        if (routerTag != null && !routerTag.isEmpty()) {
            return allExecutors.stream()
                    .filter(node -> node.getTags() != null && Arrays.asList(node.getTags()).contains(routerTag))
                    .collect(Collectors.toList());
        }

        return allExecutors.stream()
                .filter(node -> node.getCurrentLoad() < node.getMaxLoad())
                .collect(Collectors.toList());
    }

    private void markInstanceFailed(TaskInstance instance, String errorMessage) {
        instance.setStatus(TaskStatus.FAILED);
        instance.setErrorMessage(errorMessage);
        instance.setFinishTime(LocalDateTime.now());
        taskInstanceMapper.updateById(instance);
    }

    @Scheduled(fixedDelay = 5000)
    public void processRetryQueue() {
        if (!leaderElection.isLeader()) {
            return;
        }

        try {
            TaskInstance instance = (TaskInstance) redisTemplate.opsForList()
                    .rightPop(RedisKey.RETRY_QUEUE, 0, TimeUnit.MILLISECONDS);

            if (instance != null) {
                log.debug("Retrying dispatch for instance: {}", instance.getInstanceId());
                redisTemplate.opsForList().leftPush(RedisKey.TASK_DISPATCH_QUEUE, instance);
            }
        } catch (Exception e) {
            log.error("Error processing retry queue", e);
        }
    }

    public void stop() {
        running = false;
        if (dispatcherThreadPool != null) {
            dispatcherThreadPool.shutdownNow();
        }
        log.info("TaskDispatcher stopped");
    }
}
