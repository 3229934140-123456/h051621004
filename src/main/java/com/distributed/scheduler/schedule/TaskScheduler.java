package com.distributed.scheduler.schedule;

import com.distributed.scheduler.common.RedisKey;
import com.distributed.scheduler.config.SchedulerConfig;
import com.distributed.scheduler.entity.TaskDefinition;
import com.distributed.scheduler.entity.TaskInstance;
import com.distributed.scheduler.enums.NodeRole;
import com.distributed.scheduler.enums.TaskStatus;
import com.distributed.scheduler.mapper.TaskInstanceMapper;
import com.distributed.scheduler.task.TaskDefinitionService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Slf4j
@Service
@RequiredArgsConstructor
public class TaskScheduler {

    private final HashedTimeWheel timeWheel;
    private final TaskDefinitionService taskDefinitionService;
    private final TaskInstanceMapper taskInstanceMapper;
    private final RedisTemplate<String, Object> redisTemplate;
    private final RedissonClient redissonClient;
    private final SchedulerConfig schedulerConfig;

    public void start() {
        if (schedulerConfig.getNode().getRole() == NodeRole.EXECUTOR) {
            log.info("Node is executor only, skipping scheduler start");
            return;
        }

        timeWheel.addListener(this::onTaskTrigger);
        timeWheel.start();

        loadAllScheduledTasks();

        log.info("TaskScheduler started");
    }

    public void stop() {
        timeWheel.stop();
        log.info("TaskScheduler stopped");
    }

    public void loadAllScheduledTasks() {
        List<TaskDefinition> tasks = taskDefinitionService.findAllScheduledTasks();
        log.info("Loading {} scheduled tasks into time wheel", tasks.size());

        int loaded = 0;
        for (TaskDefinition task : tasks) {
            if (task.getStatus() == TaskStatus.PENDING && task.getNextFireTime() != null) {
                if (timeWheel.addTask(task)) {
                    loaded++;
                }
            }
        }

        log.info("Successfully loaded {} tasks into time wheel", loaded);
    }

    public void scheduleTask(TaskDefinition task) {
        if (task.getStatus() != TaskStatus.PENDING) {
            log.debug("Task {} is not pending, not scheduling", task.getTaskKey());
            return;
        }

        if (task.getNextFireTime() == null) {
            taskDefinitionService.updateNextFireTime(task);
        }

        timeWheel.addTask(task);
    }

    public void rescheduleTask(TaskDefinition task) {
        timeWheel.rescheduleTask(task);
    }

    public void unscheduleTask(String taskKey) {
        timeWheel.removeTask(taskKey);
    }

    private void onTaskTrigger(TaskDefinition task, LocalDateTime fireTime) {
        String lockKey = RedisKey.getTaskLockKey(task.getTaskKey());
        RLock lock = redissonClient.getLock(lockKey);

        try {
            if (!lock.tryLock(0, 30, TimeUnit.SECONDS)) {
                log.debug("Task {} is already being processed by another node", task.getTaskKey());
                return;
            }

            if (!isTaskOwner(task)) {
                log.debug("Node is not owner of task {}, skipping trigger", task.getTaskKey());
                taskDefinitionService.updateNextFireTime(task);
                return;
            }

            TaskDefinition freshTask = taskDefinitionService.getTask(task.getId());
            if (freshTask == null || freshTask.getStatus() != TaskStatus.PENDING) {
                log.debug("Task {} is no longer pending, status: {}", task.getTaskKey(),
                        freshTask != null ? freshTask.getStatus() : "null");
                return;
            }

            TaskInstance instance = taskDefinitionService.createTaskInstance(freshTask, fireTime);
            instance.setStatus(TaskStatus.PENDING);
            taskInstanceMapper.insert(instance);

            redisTemplate.opsForList().leftPush(RedisKey.TASK_DISPATCH_QUEUE, instance);

            taskDefinitionService.updateNextFireTime(freshTask);

            log.info("Triggered task: {}, instance: {}, fireTime: {}",
                    freshTask.getTaskKey(), instance.getInstanceId(), fireTime);

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("Interrupted while processing task trigger: {}", task.getTaskKey(), e);
        } catch (Exception e) {
            log.error("Error processing task trigger: {}", task.getTaskKey(), e);
        } finally {
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    private boolean isTaskOwner(TaskDefinition task) {
        String ownerNode = task.getOwnerNode();
        String currentNodeId = schedulerConfig.getNode().getNodeId();

        if (ownerNode == null || ownerNode.isEmpty()) {
            return true;
        }

        return ownerNode.equals(currentNodeId);
    }

    public int getScheduledTaskCount() {
        return timeWheel.getScheduledTaskCount();
    }

    public HashedTimeWheel getTimeWheel() {
        return timeWheel;
    }
}
