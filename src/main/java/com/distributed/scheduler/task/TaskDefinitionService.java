package com.distributed.scheduler.task;

import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.baomidou.mybatisplus.core.metadata.IPage;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.distributed.scheduler.common.RedisKey;
import com.distributed.scheduler.config.SchedulerConfig;
import com.distributed.scheduler.entity.TaskDefinition;
import com.distributed.scheduler.entity.TaskInstance;
import com.distributed.scheduler.enums.TaskStatus;
import com.distributed.scheduler.mapper.TaskDefinitionMapper;
import com.distributed.scheduler.mapper.TaskInstanceMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Slf4j
@Service
@RequiredArgsConstructor
public class TaskDefinitionService {

    private final TaskDefinitionMapper taskDefinitionMapper;
    private final TaskInstanceMapper taskInstanceMapper;
    private final RedisTemplate<String, Object> redisTemplate;
    private final RedissonClient redissonClient;
    private final SchedulerConfig schedulerConfig;

    @Transactional
    public TaskDefinition createTask(TaskDefinition task) {
        if (!CronExpressionParser.isValidExpression(task.getCronExpression())) {
            throw new IllegalArgumentException("Invalid cron expression: " + task.getCronExpression());
        }

        TaskDefinition existing = taskDefinitionMapper.findByTaskKey(task.getTaskKey());
        if (existing != null) {
            throw new IllegalArgumentException("Task key already exists: " + task.getTaskKey());
        }

        CronExpressionParser parser = new CronExpressionParser(task.getCronExpression());
        LocalDateTime nextFireTime = parser.getNextFireTime(LocalDateTime.now());

        if (task.getStatus() == null) {
            task.setStatus(TaskStatus.PENDING);
        }
        if (task.getPriority() == null) {
            task.setPriority(5);
        }
        if (task.getTimeout() == null) {
            task.setTimeout(schedulerConfig.getTask().getDefaultTimeout());
        }
        if (task.getMaxRetryCount() == null) {
            task.setMaxRetryCount(schedulerConfig.getRetry().getMaxRetryCount());
        }
        if (task.getRetryStrategy() == null) {
            task.setRetryStrategy(schedulerConfig.getRetry().getRetryStrategy());
        }
        if (task.getLoadBalanceStrategy() == null) {
            task.setLoadBalanceStrategy(schedulerConfig.getTask().getLoadBalanceStrategy());
        }

        task.setNextFireTime(nextFireTime);
        task.setCreateTime(LocalDateTime.now());
        task.setUpdateTime(LocalDateTime.now());

        taskDefinitionMapper.insert(task);

        cacheTaskDefinition(task);

        log.info("Created task: {} with next fire time: {}", task.getTaskKey(), nextFireTime);
        return task;
    }

    @Transactional
    public TaskDefinition updateTask(TaskDefinition task) {
        TaskDefinition existing = taskDefinitionMapper.selectById(task.getId());
        if (existing == null) {
            throw new IllegalArgumentException("Task not found with id: " + task.getId());
        }

        if (task.getCronExpression() != null && !task.getCronExpression().equals(existing.getCronExpression())) {
            if (!CronExpressionParser.isValidExpression(task.getCronExpression())) {
                throw new IllegalArgumentException("Invalid cron expression: " + task.getCronExpression());
            }
            CronExpressionParser parser = new CronExpressionParser(task.getCronExpression());
            task.setNextFireTime(parser.getNextFireTime(LocalDateTime.now()));
        }

        task.setUpdateTime(LocalDateTime.now());
        taskDefinitionMapper.updateById(task);

        TaskDefinition updated = taskDefinitionMapper.selectById(task.getId());
        cacheTaskDefinition(updated);

        log.info("Updated task: {}", task.getTaskKey());
        return updated;
    }

    @Transactional
    public void deleteTask(Long id) {
        TaskDefinition task = taskDefinitionMapper.selectById(id);
        if (task == null) {
            return;
        }

        taskDefinitionMapper.deleteById(id);
        redisTemplate.delete(RedisKey.getTaskDefinitionKey(task.getTaskKey()));

        log.info("Deleted task: {}", task.getTaskKey());
    }

    public TaskDefinition getTask(Long id) {
        return taskDefinitionMapper.selectById(id);
    }

    public TaskDefinition getTaskByKey(String taskKey) {
        TaskDefinition task = (TaskDefinition) redisTemplate.opsForValue().get(RedisKey.getTaskDefinitionKey(taskKey));
        if (task != null) {
            return task;
        }
        task = taskDefinitionMapper.findByTaskKey(taskKey);
        if (task != null) {
            cacheTaskDefinition(task);
        }
        return task;
    }

    public IPage<TaskDefinition> listTasks(int page, int size, String keyword, TaskStatus status) {
        QueryWrapper<TaskDefinition> wrapper = new QueryWrapper<>();
        if (keyword != null && !keyword.isEmpty()) {
            wrapper.like("task_name", keyword).or().like("task_key", keyword);
        }
        if (status != null) {
            wrapper.eq("status", status);
        }
        wrapper.orderByDesc("create_time");
        return taskDefinitionMapper.selectPage(new Page<>(page, size), wrapper);
    }

    @Transactional
    public TaskDefinition pauseTask(Long id) {
        TaskDefinition task = taskDefinitionMapper.selectById(id);
        if (task == null) {
            throw new IllegalArgumentException("Task not found with id: " + id);
        }
        task.setStatus(TaskStatus.PAUSED);
        task.setUpdateTime(LocalDateTime.now());
        taskDefinitionMapper.updateById(task);
        cacheTaskDefinition(task);
        log.info("Paused task: {}", task.getTaskKey());
        return task;
    }

    @Transactional
    public TaskDefinition resumeTask(Long id) {
        TaskDefinition task = taskDefinitionMapper.selectById(id);
        if (task == null) {
            throw new IllegalArgumentException("Task not found with id: " + id);
        }
        task.setStatus(TaskStatus.PENDING);
        CronExpressionParser parser = new CronExpressionParser(task.getCronExpression());
        task.setNextFireTime(parser.getNextFireTime(LocalDateTime.now()));
        task.setUpdateTime(LocalDateTime.now());
        taskDefinitionMapper.updateById(task);
        cacheTaskDefinition(task);
        log.info("Resumed task: {}, next fire time: {}", task.getTaskKey(), task.getNextFireTime());
        return task;
    }

    @Transactional
    public TaskDefinition triggerTaskNow(Long id) {
        TaskDefinition task = taskDefinitionMapper.selectById(id);
        if (task == null) {
            throw new IllegalArgumentException("Task not found with id: " + id);
        }

        String lockKey = RedisKey.getTaskLockKey(task.getTaskKey());
        RLock lock = redissonClient.getLock(lockKey);

        try {
            if (!lock.tryLock(0, 30, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Task is already running: " + task.getTaskKey());
            }

            TaskInstance instance = createTaskInstance(task, LocalDateTime.now());
            instance.setStatus(TaskStatus.PENDING);
            taskInstanceMapper.insert(instance);

            redisTemplate.opsForList().leftPush(RedisKey.TASK_DISPATCH_QUEUE, instance);

            log.info("Manually triggered task: {}, instance: {}", task.getTaskKey(), instance.getInstanceId());
            return task;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while acquiring task lock", e);
        } finally {
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    public List<LocalDateTime> getNextFireTimes(String cronExpression, int count) {
        if (!CronExpressionParser.isValidExpression(cronExpression)) {
            throw new IllegalArgumentException("Invalid cron expression: " + cronExpression);
        }
        CronExpressionParser parser = new CronExpressionParser(cronExpression);
        return parser.getNextFireTimes(LocalDateTime.now(), count);
    }

    public TaskInstance createTaskInstance(TaskDefinition task, LocalDateTime scheduledFireTime) {
        TaskInstance instance = new TaskInstance();
        instance.setInstanceId(UUID.randomUUID().toString().replace("-", ""));
        instance.setTaskId(task.getId());
        instance.setTaskKey(task.getTaskKey());
        instance.setTaskParams(task.getTaskParams());
        instance.setStatus(TaskStatus.PENDING);
        instance.setRetryCount(0);
        instance.setMaxRetryCount(task.getMaxRetryCount());
        instance.setScheduledFireTime(scheduledFireTime);
        instance.setCreateTime(LocalDateTime.now());
        instance.setUpdateTime(LocalDateTime.now());
        return instance;
    }

    public List<TaskDefinition> findTasksToFire(LocalDateTime time) {
        return taskDefinitionMapper.findTasksToFire(time);
    }

    public List<TaskDefinition> findAllScheduledTasks() {
        return taskDefinitionMapper.findAllScheduledTasks();
    }

    public List<TaskDefinition> findTasksByOwner(String nodeId) {
        return taskDefinitionMapper.findTasksByOwner(nodeId);
    }

    public List<TaskDefinition> findUnassignedTasks() {
        return taskDefinitionMapper.findUnassignedTasks();
    }

    @Transactional
    public void updateNextFireTime(TaskDefinition task) {
        CronExpressionParser parser = new CronExpressionParser(task.getCronExpression());
        LocalDateTime nextFireTime = parser.getNextFireTime(task.getNextFireTime() != null ? task.getNextFireTime() : LocalDateTime.now());
        task.setLastFireTime(task.getNextFireTime());
        task.setNextFireTime(nextFireTime);
        task.setUpdateTime(LocalDateTime.now());
        taskDefinitionMapper.updateById(task);
        cacheTaskDefinition(task);
    }

    @Transactional
    public void assignTaskOwner(String taskKey, String nodeId) {
        TaskDefinition task = taskDefinitionMapper.findByTaskKey(taskKey);
        if (task != null) {
            task.setOwnerNode(nodeId);
            task.setUpdateTime(LocalDateTime.now());
            taskDefinitionMapper.updateById(task);
            cacheTaskDefinition(task);
        }
    }

    private void cacheTaskDefinition(TaskDefinition task) {
        redisTemplate.opsForValue().set(RedisKey.getTaskDefinitionKey(task.getTaskKey()), task);
    }
}
