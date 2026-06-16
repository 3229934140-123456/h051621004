package com.distributed.scheduler.ha;

import com.distributed.scheduler.common.RedisKey;
import com.distributed.scheduler.config.SchedulerConfig;
import com.distributed.scheduler.coordinator.LeaderElection;
import com.distributed.scheduler.coordinator.NodeRegistry;
import com.distributed.scheduler.coordinator.TaskSharding;
import com.distributed.scheduler.entity.TaskDefinition;
import com.distributed.scheduler.entity.TaskInstance;
import com.distributed.scheduler.enums.TaskStatus;
import com.distributed.scheduler.mapper.TaskInstanceMapper;
import com.distributed.scheduler.schedule.TaskScheduler;
import com.distributed.scheduler.task.TaskDefinitionService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class TaskFailoverManager {

    private final TaskDefinitionService taskDefinitionService;
    private final NodeRegistry nodeRegistry;
    private final LeaderElection leaderElection;
    private final TaskSharding taskSharding;
    private final TaskScheduler taskScheduler;
    private final TaskInstanceMapper taskInstanceMapper;
    private final RedisTemplate<String, Object> redisTemplate;
    private final SchedulerConfig schedulerConfig;

    @Scheduled(fixedDelay = 30000)
    public void checkAndRecoverOrphanedTasks() {
        if (!leaderElection.isLeader()) {
            return;
        }

        try {
            List<TaskDefinition> unassignedTasks = taskDefinitionService.findUnassignedTasks();

            for (TaskDefinition task : unassignedTasks) {
                log.info("Recovering orphaned task: {}", task.getTaskKey());
                taskSharding.assignTaskToOwner(task);
                taskScheduler.scheduleTask(task);
            }

            if (!unassignedTasks.isEmpty()) {
                log.info("Recovered {} orphaned tasks", unassignedTasks.size());
            }

        } catch (Exception e) {
            log.error("Error recovering orphaned tasks", e);
        }
    }

    @Scheduled(fixedDelay = 60000)
    public void verifyTaskOwnership() {
        if (!leaderElection.isLeader()) {
            return;
        }

        try {
            List<TaskDefinition> scheduledTasks = taskDefinitionService.findAllScheduledTasks();
            int corrected = 0;

            for (TaskDefinition task : scheduledTasks) {
                String assignedOwner = task.getOwnerNode();
                String correctOwner = taskSharding.getTaskOwner(task.getTaskKey());

                if (correctOwner != null && !correctOwner.equals(assignedOwner)) {
                    log.info("Correcting task ownership for {}: {} -> {}",
                            task.getTaskKey(), assignedOwner, correctOwner);
                    taskDefinitionService.assignTaskOwner(task.getTaskKey(), correctOwner);
                    corrected++;
                }
            }

            if (corrected > 0) {
                log.info("Corrected ownership for {} tasks", corrected);
            }

        } catch (Exception e) {
            log.error("Error verifying task ownership", e);
        }
    }

    @Scheduled(fixedDelay = 120000)
    public void rebuildTaskScheduling() {
        if (!leaderElection.isLeader()) {
            return;
        }

        try {
            taskSharding.rebuildHashRing();
            taskSharding.rebalanceTasks();
            taskScheduler.loadAllScheduledTasks();

            log.info("Rebuilt task scheduling state");

        } catch (Exception e) {
            log.error("Error rebuilding task scheduling", e);
        }
    }

    public boolean triggerManualFailover(String failedNodeId) {
        if (!leaderElection.isLeader()) {
            throw new IllegalStateException("Only leader can trigger manual failover");
        }

        log.info("Manual failover triggered for node: {}", failedNodeId);

        try {
            taskSharding.handleNodeFailure(failedNodeId);
            return true;
        } catch (Exception e) {
            log.error("Manual failover failed for node: {}", failedNodeId, e);
            return false;
        }
    }

    public void reassignAllTasks() {
        if (!leaderElection.isLeader()) {
            throw new IllegalStateException("Only leader can reassign tasks");
        }

        log.info("Reassigning all tasks");

        try {
            taskSharding.rebuildHashRing();
            taskSharding.rebalanceTasks();
        } catch (Exception e) {
            log.error("Error reassigning tasks", e);
            throw new RuntimeException("Failed to reassign tasks", e);
        }
    }

    public String getDeadLetterQueueSize() {
        Long size = redisTemplate.opsForList().size(RedisKey.DEAD_LETTER_QUEUE);
        return size != null ? size.toString() : "0";
    }

    public boolean retryDeadLetterTask(String instanceId) {
        if (!leaderElection.isLeader()) {
            throw new IllegalStateException("Only leader can retry dead letter tasks");
        }

        try {
            List<Object> items = redisTemplate.opsForList().range(RedisKey.DEAD_LETTER_QUEUE, 0, -1);
            if (items != null) {
                for (Object item : items) {
                    TaskInstance instance = (TaskInstance) item;
                    if (instance.getInstanceId().equals(instanceId)) {
                        redisTemplate.opsForList().remove(RedisKey.DEAD_LETTER_QUEUE, 1, item);

                        TaskInstance retryInstance = new TaskInstance();
                        retryInstance.setInstanceId(UUID.randomUUID().toString().replace("-", ""));
                        retryInstance.setTaskId(instance.getTaskId());
                        retryInstance.setTaskKey(instance.getTaskKey());
                        retryInstance.setTaskParams(instance.getTaskParams());
                        retryInstance.setRetryCount(0);
                        retryInstance.setMaxRetryCount(instance.getMaxRetryCount());
                        retryInstance.setScheduledFireTime(LocalDateTime.now());
                        retryInstance.setCreateTime(LocalDateTime.now());
                        retryInstance.setUpdateTime(LocalDateTime.now());
                        retryInstance.setStatus(TaskStatus.PENDING);
                        taskInstanceMapper.insert(retryInstance);

                        redisTemplate.opsForList().leftPush(RedisKey.TASK_DISPATCH_QUEUE, retryInstance);

                        log.info("Resurrected dead letter task: {}", instanceId);
                        return true;
                    }
                }
            }
            return false;
        } catch (Exception e) {
            log.error("Error retrying dead letter task: {}", instanceId, e);
            return false;
        }
    }
}
