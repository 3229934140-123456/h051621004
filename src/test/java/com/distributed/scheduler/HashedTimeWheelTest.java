package com.distributed.scheduler;

import com.distributed.scheduler.entity.TaskDefinition;
import com.distributed.scheduler.enums.TaskStatus;
import com.distributed.scheduler.enums.TaskType;
import com.distributed.scheduler.schedule.HashedTimeWheel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

public class HashedTimeWheelTest {

    private HashedTimeWheel timeWheel;

    @BeforeEach
    public void setUp() {
        timeWheel = new HashedTimeWheel(100, 60, 50);
    }

    @AfterEach
    public void tearDown() {
        if (timeWheel.isRunning()) {
            timeWheel.stop();
        }
    }

    @Test
    public void testStartAndStop() {
        assertFalse(timeWheel.isRunning());

        timeWheel.start();
        assertTrue(timeWheel.isRunning());

        timeWheel.stop();
        assertFalse(timeWheel.isRunning());
    }

    @Test
    public void testAddTask() {
        TaskDefinition task = createTestTask("task1", LocalDateTime.now().plusSeconds(1));

        boolean added = timeWheel.addTask(task);
        assertTrue(added);
        assertEquals(1, timeWheel.getScheduledTaskCount());
    }

    @Test
    public void testRemoveTask() {
        TaskDefinition task = createTestTask("task1", LocalDateTime.now().plusSeconds(1));

        timeWheel.addTask(task);
        assertEquals(1, timeWheel.getScheduledTaskCount());

        boolean removed = timeWheel.removeTask("task1");
        assertTrue(removed);
        assertEquals(0, timeWheel.getScheduledTaskCount());
    }

    @Test
    public void testRemoveNonExistentTask() {
        boolean removed = timeWheel.removeTask("nonexistent");
        assertFalse(removed);
    }

    @Test
    public void testRescheduleTask() {
        TaskDefinition task = createTestTask("task1", LocalDateTime.now().plusSeconds(1));

        timeWheel.addTask(task);
        assertEquals(1, timeWheel.getScheduledTaskCount());

        task.setNextFireTime(LocalDateTime.now().plusSeconds(5));
        boolean rescheduled = timeWheel.rescheduleTask(task);
        assertTrue(rescheduled);
        assertEquals(1, timeWheel.getScheduledTaskCount());
    }

    @Test
    public void testTaskTrigger() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        List<String> triggeredTasks = new ArrayList<>();

        timeWheel.addListener((task, fireTime) -> {
            triggeredTasks.add(task.getTaskKey());
            latch.countDown();
        });

        TaskDefinition task = createTestTask("triggerTask", LocalDateTime.now().plusMillis(300));
        timeWheel.addTask(task);

        timeWheel.start();

        boolean triggered = latch.await(2, TimeUnit.SECONDS);
        assertTrue(triggered, "Task should have been triggered");
        assertTrue(triggeredTasks.contains("triggerTask"));
    }

    @Test
    public void testMultipleTasksTrigger() throws InterruptedException {
        int taskCount = 10;
        CountDownLatch latch = new CountDownLatch(taskCount);
        AtomicInteger triggerCount = new AtomicInteger(0);

        timeWheel.addListener((task, fireTime) -> {
            triggerCount.incrementAndGet();
            latch.countDown();
        });

        timeWheel.start();

        for (int i = 0; i < taskCount; i++) {
            TaskDefinition task = createTestTask("task" + i, LocalDateTime.now().plusMillis(200 + i * 50));
            timeWheel.addTask(task);
        }

        boolean allTriggered = latch.await(5, TimeUnit.SECONDS);
        assertTrue(allTriggered, "All tasks should have been triggered");
        assertEquals(taskCount, triggerCount.get());
    }

    @Test
    public void testPastTaskNotAdded() {
        TaskDefinition task = createTestTask("pastTask", LocalDateTime.now().minusSeconds(5));

        boolean added = timeWheel.addTask(task);
        assertFalse(added, "Past task should not be added");
        assertEquals(0, timeWheel.getScheduledTaskCount());
    }

    @Test
    public void testTaskWithNoNextFireTime() {
        TaskDefinition task = createTestTask("noTimeTask", null);

        boolean added = timeWheel.addTask(task);
        assertFalse(added);
        assertEquals(0, timeWheel.getScheduledTaskCount());
    }

    @Test
    public void testDuplicateTaskAdd() {
        TaskDefinition task = createTestTask("dupTask", LocalDateTime.now().plusSeconds(1));

        boolean added1 = timeWheel.addTask(task);
        assertTrue(added1);
        assertEquals(1, timeWheel.getScheduledTaskCount());

        boolean added2 = timeWheel.addTask(task);
        assertTrue(added2);
        assertEquals(1, timeWheel.getScheduledTaskCount());
    }

    @Test
    public void testGetScheduledTasks() {
        TaskDefinition task1 = createTestTask("task1", LocalDateTime.now().plusSeconds(1));
        TaskDefinition task2 = createTestTask("task2", LocalDateTime.now().plusSeconds(2));

        timeWheel.addTask(task1);
        timeWheel.addTask(task2);

        List<HashedTimeWheel.TimerTask> scheduled = timeWheel.getScheduledTasks();
        assertEquals(2, scheduled.size());

        List<String> taskKeys = scheduled.stream()
                .map(HashedTimeWheel.TimerTask::getTaskKey)
                .toList();

        assertTrue(taskKeys.contains("task1"));
        assertTrue(taskKeys.contains("task2"));
    }

    @Test
    public void testTickProgress() throws InterruptedException {
        timeWheel.start();
        Thread.sleep(500);

        long tick = timeWheel.getCurrentTick();
        assertTrue(tick > 0, "Tick should have advanced");

        Thread.sleep(300);
        long newTick = timeWheel.getCurrentTick();
        assertTrue(newTick > tick, "Tick should have advanced further");
    }

    @Test
    public void testRecurringTask() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(2);
        AtomicInteger triggerCount = new AtomicInteger(0);

        timeWheel.addListener((task, fireTime) -> {
            int count = triggerCount.incrementAndGet();
            latch.countDown();
            System.out.println("Task " + task.getTaskKey() + " triggered at " + fireTime + ", count: " + count);
        });

        TaskDefinition task = createTestTask("recurringTask", LocalDateTime.now().plusMillis(200));
        timeWheel.addTask(task);

        timeWheel.start();

        boolean triggeredTwice = latch.await(3, TimeUnit.SECONDS);
        assertTrue(triggeredTwice, "Task should have been triggered twice");
    }

    private TaskDefinition createTestTask(String taskKey, LocalDateTime nextFireTime) {
        TaskDefinition task = new TaskDefinition();
        task.setId((long) (Math.random() * 1000));
        task.setTaskName("Test Task - " + taskKey);
        task.setTaskKey(taskKey);
        task.setTaskType(TaskType.HTTP);
        task.setCronExpression("0 * * * * ?");
        task.setStatus(TaskStatus.PENDING);
        task.setNextFireTime(nextFireTime);
        task.setTargetAddress("http://example.com");
        return task;
    }
}
