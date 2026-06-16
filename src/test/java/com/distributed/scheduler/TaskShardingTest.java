package com.distributed.scheduler;

import com.distributed.scheduler.config.SchedulerConfig;
import com.distributed.scheduler.coordinator.LeaderElection;
import com.distributed.scheduler.coordinator.NodeRegistry;
import com.distributed.scheduler.coordinator.TaskSharding;
import com.distributed.scheduler.entity.SchedulerNode;
import com.distributed.scheduler.entity.TaskDefinition;
import com.distributed.scheduler.enums.NodeRole;
import com.distributed.scheduler.enums.NodeStatus;
import com.distributed.scheduler.task.TaskDefinitionService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.RedisTemplate;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
public class TaskShardingTest {

    @Mock
    private TaskDefinitionService taskDefinitionService;

    @Mock
    private NodeRegistry nodeRegistry;

    @Mock
    private LeaderElection leaderElection;

    @Mock
    private RedisTemplate<String, Object> redisTemplate;

    @Mock
    private SchedulerConfig schedulerConfig;

    private TaskSharding taskSharding;

    @BeforeEach
    public void setUp() {
        taskSharding = new TaskSharding(
                taskDefinitionService,
                nodeRegistry,
                leaderElection,
                redisTemplate,
                schedulerConfig
        );
    }

    @Test
    public void testRebuildHashRing() {
        List<SchedulerNode> nodes = createTestNodes(3);
        when(nodeRegistry.getOnlineNodes()).thenReturn(nodes);

        taskSharding.rebuildHashRing();

        assertEquals(3, taskSharding.getShardCount());
        assertTrue(taskSharding.getConsistentHashRing().size() > 0);
    }

    @Test
    public void testGetTaskOwner() {
        List<SchedulerNode> nodes = createTestNodes(5);
        when(nodeRegistry.getOnlineNodes()).thenReturn(nodes);

        taskSharding.rebuildHashRing();

        String owner1 = taskSharding.getTaskOwner("task-1");
        String owner2 = taskSharding.getTaskOwner("task-2");
        String owner3 = taskSharding.getTaskOwner("task-1");

        assertNotNull(owner1);
        assertNotNull(owner2);
        assertEquals(owner1, owner3, "Same task should always map to same owner");

        boolean nodesExist = nodes.stream().anyMatch(n -> n.getNodeId().equals(owner1));
        assertTrue(nodesExist, "Owner should be one of the registered nodes");
    }

    @Test
    public void testGetTaskOwnerEmptyRing() {
        String owner = taskSharding.getTaskOwner("task-1");
        assertNull(owner, "Empty ring should return null owner");
    }

    @Test
    public void testConsistentHashingMinimalRemapping() {
        List<SchedulerNode> initialNodes = createTestNodes(5);
        when(nodeRegistry.getOnlineNodes()).thenReturn(initialNodes);

        taskSharding.rebuildHashRing();

        int taskCount = 100;
        List<String> originalOwners = new ArrayList<>();
        for (int i = 0; i < taskCount; i++) {
            originalOwners.add(taskSharding.getTaskOwner("task-" + i));
        }

        List<SchedulerNode> reducedNodes = createTestNodes(4);
        when(nodeRegistry.getOnlineNodes()).thenReturn(reducedNodes);
        taskSharding.rebuildHashRing();

        int remapped = 0;
        for (int i = 0; i < taskCount; i++) {
            String newOwner = taskSharding.getTaskOwner("task-" + i);
            if (!originalOwners.get(i).equals(newOwner)) {
                remapped++;
            }
        }

        double remapPercentage = (double) remapped / taskCount * 100;
        assertTrue(remapPercentage < 30,
                "Consistent hashing should remap less than 30% of tasks when removing 1/5 nodes, but remapped " +
                        remapPercentage + "%");

        System.out.println("Remapped " + remapped + "/" + taskCount + " tasks (" + remapPercentage + "%)");
    }

    @Test
    public void testAssignTaskToOwner() {
        List<SchedulerNode> nodes = createTestNodes(3);
        when(nodeRegistry.getOnlineNodes()).thenReturn(nodes);

        taskSharding.rebuildHashRing();

        TaskDefinition task = createTestTask("test-task-1");

        doNothing().when(taskDefinitionService).assignTaskOwner(anyString(), anyString());

        taskSharding.assignTaskToOwner(task);

        verify(taskDefinitionService, times(1)).assignTaskOwner(eq("test-task-1"), anyString());

        List<String> tasksForNode = taskSharding.getTasksForNode(task.getOwnerNode());
        assertTrue(tasksForNode.contains("test-task-1"));
    }

    @Test
    public void testRebalanceTasks() {
        List<SchedulerNode> nodes = createTestNodes(3);
        when(nodeRegistry.getOnlineNodes()).thenReturn(nodes);
        when(leaderElection.isLeader()).thenReturn(true);

        taskSharding.rebuildHashRing();

        List<TaskDefinition> tasks = new ArrayList<>();
        for (int i = 0; i < 30; i++) {
            tasks.add(createTestTask("rebalance-task-" + i));
        }
        when(taskDefinitionService.findAllScheduledTasks()).thenReturn(tasks);

        taskSharding.rebalanceTasks();

        for (SchedulerNode node : nodes) {
            List<String> nodeTasks = taskSharding.getTasksForNode(node.getNodeId());
            System.out.println("Node " + node.getNodeId() + " has " + nodeTasks.size() + " tasks");
            assertTrue(nodeTasks.size() > 0, "Each node should have some tasks");
        }

        verify(taskDefinitionService, atLeast(1)).assignTaskOwner(anyString(), anyString());
    }

    @Test
    public void testHandleNodeFailure() {
        List<SchedulerNode> initialNodes = createTestNodes(3);
        when(nodeRegistry.getOnlineNodes()).thenReturn(initialNodes);

        taskSharding.rebuildHashRing();

        List<TaskDefinition> tasks = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            TaskDefinition task = createTestTask("failover-task-" + i);
            tasks.add(task);
            taskSharding.assignTaskToOwner(task);
        }

        when(taskDefinitionService.getTaskByKey(anyString())).thenAnswer(invocation -> {
            String taskKey = invocation.getArgument(0);
            return tasks.stream()
                    .filter(t -> t.getTaskKey().equals(taskKey))
                    .findFirst()
                    .orElse(null);
        });

        String failedNodeId = initialNodes.get(0).getNodeId();
        List<String> failedNodeTasks = taskSharding.getTasksForNode(failedNodeId);
        int orphanedTaskCount = failedNodeTasks.size();

        System.out.println("Failing node " + failedNodeId + " with " + orphanedTaskCount + " tasks");

        List<SchedulerNode> remainingNodes = new ArrayList<>(initialNodes.subList(1, 3));
        when(nodeRegistry.getOnlineNodes()).thenReturn(remainingNodes);

        taskSharding.handleNodeFailure(failedNodeId);

        List<String> tasksAfterFailover = taskSharding.getTasksForNode(failedNodeId);
        assertEquals(0, tasksAfterFailover.size(),
                "Failed node should have no tasks assigned after failover");

        for (SchedulerNode node : remainingNodes) {
            List<String> nodeTasks = taskSharding.getTasksForNode(node.getNodeId());
            System.out.println("Node " + node.getNodeId() + " now has " + nodeTasks.size() + " tasks");
            assertTrue(nodeTasks.size() > 0, "Remaining nodes should have picked up orphaned tasks");
        }

        assertEquals(2, taskSharding.getShardCount(),
                "Shard count should be 2 after removing one node");
    }

    @Test
    public void testGetTasksForNonExistentNode() {
        List<String> tasks = taskSharding.getTasksForNode("non-existent-node");
        assertNotNull(tasks);
        assertTrue(tasks.isEmpty());
    }

    @Test
    public void testMultipleNodeAdditions() {
        for (int nodeCount = 1; nodeCount <= 5; nodeCount++) {
            List<SchedulerNode> nodes = createTestNodes(nodeCount);
            when(nodeRegistry.getOnlineNodes()).thenReturn(nodes);
            taskSharding.rebuildHashRing();

            assertEquals(nodeCount, taskSharding.getShardCount(),
                    "Shard count should match node count: " + nodeCount);
        }
    }

    private List<SchedulerNode> createTestNodes(int count) {
        List<SchedulerNode> nodes = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            SchedulerNode node = new SchedulerNode();
            node.setNodeId("scheduler-node-" + i);
            node.setHost("10.0.0." + (10 + i));
            node.setPort(8080);
            node.setRole(NodeRole.ALL);
            node.setStatus(NodeStatus.ONLINE);
            node.setRegisterTime(LocalDateTime.now());
            node.setLastHeartbeatTime(LocalDateTime.now());
            nodes.add(node);
        }
        return nodes;
    }

    private TaskDefinition createTestTask(String taskKey) {
        TaskDefinition task = new TaskDefinition();
        task.setId((long) (Math.random() * 10000));
        task.setTaskName("Test Task " + taskKey);
        task.setTaskKey(taskKey);
        task.setCronExpression("0 * * * * ?");
        return task;
    }
}
