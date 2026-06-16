package com.distributed.scheduler.schedule;

import com.distributed.scheduler.entity.TaskDefinition;
import com.distributed.scheduler.entity.TaskInstance;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

@Slf4j
@Component
public class HashedTimeWheel {

    private final long tickDurationMs;
    private final int wheelSize;
    private final long preTriggerThreshold;

    private final WheelBucket[] wheel;
    private final Map<String, TimerTask> taskMap = new ConcurrentHashMap<>();

    private final AtomicInteger currentTick = new AtomicInteger(0);
    private final AtomicBoolean running = new AtomicBoolean(false);
    private volatile Thread workerThread;

    private volatile long startTime;

    @FunctionalInterface
    public interface TaskTriggerListener {
        void onTrigger(TaskDefinition task, LocalDateTime fireTime);
    }

    private final List<TaskTriggerListener> listeners = new ArrayList<>();

    public HashedTimeWheel() {
        this(100, 600, 1000);
    }

    public HashedTimeWheel(long tickDurationMs, int wheelSize, long preTriggerThreshold) {
        this.tickDurationMs = tickDurationMs;
        this.wheelSize = wheelSize;
        this.preTriggerThreshold = preTriggerThreshold;
        this.wheel = new WheelBucket[wheelSize];
        for (int i = 0; i < wheelSize; i++) {
            this.wheel[i] = new WheelBucket();
        }
    }

    public void addListener(TaskTriggerListener listener) {
        listeners.add(listener);
    }

    public void start() {
        if (running.compareAndSet(false, true)) {
            startTime = System.currentTimeMillis();
            workerThread = new Thread(this::run, "hashed-time-wheel");
            workerThread.setDaemon(true);
            workerThread.start();
            log.info("HashedTimeWheel started with tickDuration={}ms, wheelSize={}", tickDurationMs, wheelSize);
        }
    }

    public void stop() {
        if (running.compareAndSet(true, false)) {
            if (workerThread != null) {
                workerThread.interrupt();
            }
            log.info("HashedTimeWheel stopped");
        }
    }

    private void run() {
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                long tickStartTime = System.currentTimeMillis();
                int tick = currentTick.getAndIncrement();
                int bucketIndex = tick % wheelSize;

                WheelBucket bucket = wheel[bucketIndex];
                long currentTime = startTime + (long) tick * tickDurationMs;

                processBucket(bucket, currentTime, tick);

                long elapsed = System.currentTimeMillis() - tickStartTime;
                long sleepTime = tickDurationMs - elapsed;
                if (sleepTime > 0) {
                    Thread.sleep(sleepTime);
                } else if (sleepTime < -tickDurationMs) {
                    log.warn("Time wheel is running behind by {}ms", -sleepTime);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                log.error("Error in time wheel tick", e);
            }
        }
    }

    private void processBucket(WheelBucket bucket, long currentTime, long tick) {
        Iterator<TimerTask> iterator = bucket.tasks.iterator();
        while (iterator.hasNext()) {
            TimerTask timerTask = iterator.next();

            if (timerTask.remainingRounds > 0) {
                timerTask.remainingRounds--;
                continue;
            }

            long taskTime = timerTask.triggerTime;
            long timeDiff = taskTime - currentTime;

            if (timeDiff <= preTriggerThreshold) {
                iterator.remove();
                taskMap.remove(timerTask.taskKey);

                LocalDateTime fireTime = LocalDateTime.ofInstant(
                        java.time.Instant.ofEpochMilli(taskTime),
                        ZoneId.systemDefault()
                );

                for (TaskTriggerListener listener : listeners) {
                    try {
                        listener.onTrigger(timerTask.task, fireTime);
                    } catch (Exception e) {
                        log.error("Error in task trigger listener for task: {}", timerTask.taskKey, e);
                    }
                }

                if (timerTask.isRecurring) {
                    scheduleNextOccurrence(timerTask.task);
                }

                log.debug("Triggered task: {} at {}", timerTask.taskKey, fireTime);
            }
        }
    }

    public boolean addTask(TaskDefinition task) {
        if (task.getNextFireTime() == null) {
            log.warn("Task {} has no next fire time", task.getTaskKey());
            return false;
        }

        if (taskMap.containsKey(task.getTaskKey())) {
            removeTask(task.getTaskKey());
        }

        long triggerTime = task.getNextFireTime().atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
        long currentTime = System.currentTimeMillis();

        if (triggerTime < currentTime - 1000) {
            log.warn("Task {} trigger time {} is in the past, skipping", task.getTaskKey(), triggerTime);
            return false;
        }

        long delay = triggerTime - currentTime;
        long totalTicks = delay / tickDurationMs;
        int bucketIndex = (int) ((currentTick.get() + totalTicks) % wheelSize);
        long remainingRounds = totalTicks / wheelSize;

        TimerTask timerTask = new TimerTask(task, triggerTime, remainingRounds, true);
        wheel[bucketIndex].tasks.add(timerTask);
        taskMap.put(task.getTaskKey(), timerTask);

        log.debug("Added task {} to time wheel, bucket={}, rounds={}, delay={}ms",
                task.getTaskKey(), bucketIndex, remainingRounds, delay);

        return true;
    }

    public boolean removeTask(String taskKey) {
        TimerTask timerTask = taskMap.remove(taskKey);
        if (timerTask != null) {
            for (WheelBucket bucket : wheel) {
                bucket.tasks.remove(timerTask);
            }
            log.debug("Removed task {} from time wheel", taskKey);
            return true;
        }
        return false;
    }

    public boolean rescheduleTask(TaskDefinition task) {
        removeTask(task.getTaskKey());
        return addTask(task);
    }

    private void scheduleNextOccurrence(TaskDefinition task) {
        try {
            LocalDateTime nextFireTime = calculateNextFireTime(task);
            if (nextFireTime != null) {
                task.setNextFireTime(nextFireTime);
                addTask(task);
            }
        } catch (Exception e) {
            log.error("Failed to schedule next occurrence for task: {}", task.getTaskKey(), e);
        }
    }

    private LocalDateTime calculateNextFireTime(TaskDefinition task) {
        try {
            com.distributed.scheduler.task.CronExpressionParser parser =
                    new com.distributed.scheduler.task.CronExpressionParser(task.getCronExpression());
            return parser.getNextFireTime(task.getNextFireTime() != null ? task.getNextFireTime() : LocalDateTime.now());
        } catch (Exception e) {
            log.error("Failed to calculate next fire time for task: {}", task.getTaskKey(), e);
            return null;
        }
    }

    public int getScheduledTaskCount() {
        return taskMap.size();
    }

    public long getCurrentTick() {
        return currentTick.get();
    }

    public boolean isRunning() {
        return running.get();
    }

    public List<TimerTask> getScheduledTasks() {
        return new ArrayList<>(taskMap.values());
    }

    @Getter
    public static class TimerTask {
        private final TaskDefinition task;
        private final String taskKey;
        private final long triggerTime;
        private long remainingRounds;
        private final boolean isRecurring;

        public TimerTask(TaskDefinition task, long triggerTime, long remainingRounds, boolean isRecurring) {
            this.task = task;
            this.taskKey = task.getTaskKey();
            this.triggerTime = triggerTime;
            this.remainingRounds = remainingRounds;
            this.isRecurring = isRecurring;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            TimerTask timerTask = (TimerTask) o;
            return taskKey.equals(timerTask.taskKey);
        }

        @Override
        public int hashCode() {
            return taskKey.hashCode();
        }
    }

    private static class WheelBucket {
        final Queue<TimerTask> tasks = new ConcurrentLinkedQueue<>();
    }
}
