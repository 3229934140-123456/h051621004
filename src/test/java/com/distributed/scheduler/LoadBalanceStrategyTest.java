package com.distributed.scheduler;

import com.distributed.scheduler.dispatch.*;
import com.distributed.scheduler.entity.SchedulerNode;
import com.distributed.scheduler.entity.TaskDefinition;
import com.distributed.scheduler.entity.TaskInstance;
import com.distributed.scheduler.enums.NodeRole;
import com.distributed.scheduler.enums.NodeStatus;
import com.distributed.scheduler.enums.TaskType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

public class LoadBalanceStrategyTest {

    private List<SchedulerNode> nodes;
    private TaskDefinition task;
    private TaskInstance instance;

    @BeforeEach
    public void setUp() {
        nodes = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            SchedulerNode node = new SchedulerNode();
            node.setNodeId("node-" + i);
            node.setHost("192.168.1." + (100 + i));
            node.setPort(8080);
            node.setRole(NodeRole.ALL);
            node.setStatus(NodeStatus.ONLINE);
            node.setWeight(i + 1);
            node.setCurrentLoad(i * 10);
            node.setMaxLoad(100);
            nodes.add(node);
        }

        task = new TaskDefinition();
        task.setTaskKey("test-task");
        task.setTaskType(TaskType.HTTP);
        task.setPriority(5);

        instance = new TaskInstance();
        instance.setInstanceId("test-instance-1");
        instance.setTaskKey("test-task");
    }

    @Test
    public void testRoundRobinStrategy() {
        RoundRobinStrategy strategy = new RoundRobinStrategy();
        assertEquals("ROUND_ROBIN", strategy.getName());

        List<String> selectedNodes = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            SchedulerNode selected = strategy.select(nodes, task, instance);
            assertNotNull(selected);
            selectedNodes.add(selected.getNodeId());
        }

        for (int i = 0; i < 10; i++) {
            String expectedNode = "node-" + (i % 5);
            assertEquals(expectedNode, selectedNodes.get(i),
                    "Round robin should select nodes in order at index " + i);
        }
    }

    @Test
    public void testRoundRobinEmptyNodes() {
        RoundRobinStrategy strategy = new RoundRobinStrategy();
        SchedulerNode selected = strategy.select(new ArrayList<>(), task, instance);
        assertNull(selected);
    }

    @Test
    public void testLeastLoadStrategy() {
        LeastLoadStrategy strategy = new LeastLoadStrategy();
        assertEquals("LEAST_LOAD", strategy.getName());

        SchedulerNode selected = strategy.select(nodes, task, instance);
        assertNotNull(selected);
        assertEquals("node-0", selected.getNodeId(),
                "Should select node with least load (node-0 has load 0)");

        nodes.get(0).setCurrentLoad(100);
        selected = strategy.select(nodes, task, instance);
        assertEquals("node-1", selected.getNodeId(),
                "Should select node with next least load (node-1 has load 10)");
    }

    @Test
    public void testLeastLoadWithSameLoad() {
        LeastLoadStrategy strategy = new LeastLoadStrategy();

        for (SchedulerNode node : nodes) {
            node.setCurrentLoad(50);
        }

        SchedulerNode selected = strategy.select(nodes, task, instance);
        assertNotNull(selected);
        assertEquals(50, selected.getCurrentLoad());
    }

    @Test
    public void testConsistentHashStrategy() {
        ConsistentHashStrategy strategy = new ConsistentHashStrategy();
        assertEquals("CONSISTENT_HASH", strategy.getName());

        SchedulerNode selected1 = strategy.select(nodes, task, instance);
        assertNotNull(selected1);

        TaskInstance instance2 = new TaskInstance();
        instance2.setInstanceId("test-instance-2");
        instance2.setTaskKey("test-task-2");

        SchedulerNode selected2 = strategy.select(nodes, task, instance2);
        assertNotNull(selected2);

        SchedulerNode selected3 = strategy.select(nodes, task, instance);
        assertEquals(selected1.getNodeId(), selected3.getNodeId(),
                "Same instance should always map to same node");
    }

    @Test
    public void testConsistentHashNodeRemoval() {
        ConsistentHashStrategy strategy = new ConsistentHashStrategy();

        List<String> originalAssignments = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            TaskInstance inst = new TaskInstance();
            inst.setInstanceId("inst-" + i);
            SchedulerNode selected = strategy.select(nodes, task, inst);
            originalAssignments.add(selected.getNodeId());
        }

        List<SchedulerNode> reducedNodes = new ArrayList<>(nodes.subList(0, 4));

        int unchanged = 0;
        for (int i = 0; i < 10; i++) {
            TaskInstance inst = new TaskInstance();
            inst.setInstanceId("inst-" + i);
            SchedulerNode selected = strategy.select(reducedNodes, task, inst);
            if (selected.getNodeId().equals(originalAssignments.get(i))) {
                unchanged++;
            }
        }

        assertTrue(unchanged >= 6,
                "Consistent hash should maintain most mappings after node removal, but only " + unchanged + "/10 unchanged");
    }

    @Test
    public void testRandomStrategy() {
        RandomStrategy strategy = new RandomStrategy();
        assertEquals("RANDOM", strategy.getName());

        List<String> selected = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            SchedulerNode node = strategy.select(nodes, task, instance);
            assertNotNull(node);
            selected.add(node.getNodeId());
        }

        long distinctNodes = selected.stream().distinct().count();
        assertTrue(distinctNodes > 1, "Random should select multiple different nodes");
    }

    @Test
    public void testWeightedRoundRobinStrategy() {
        WeightedRoundRobinStrategy strategy = new WeightedRoundRobinStrategy();
        assertEquals("WEIGHTED_ROUND_ROBIN", strategy.getName());

        int totalWeight = nodes.stream().mapToInt(SchedulerNode::getWeight).sum();

        List<String> selections = new ArrayList<>();
        for (int i = 0; i < totalWeight * 3; i++) {
            SchedulerNode selected = strategy.select(nodes, task, instance);
            assertNotNull(selected);
            selections.add(selected.getNodeId());
        }

        for (int i = 0; i < nodes.size(); i++) {
            SchedulerNode node = nodes.get(i);
            int expectedCount = node.getWeight() * 3;
            long actualCount = selections.stream()
                    .filter(id -> id.equals(node.getNodeId()))
                    .count();
            assertEquals(expectedCount, actualCount,
                    "Node " + node.getNodeId() + " with weight " + node.getWeight() +
                            " should be selected " + expectedCount + " times, but was " + actualCount);
        }
    }

    @Test
    public void testWeightedRoundRobinDefaultWeight() {
        WeightedRoundRobinStrategy strategy = new WeightedRoundRobinStrategy();

        for (SchedulerNode node : nodes) {
            node.setWeight(null);
        }

        SchedulerNode selected = strategy.select(nodes, task, instance);
        assertNotNull(selected);
    }

    @Test
    public void testAllStrategiesWithEmptyNodes() {
        List<SchedulerNode> emptyNodes = new ArrayList<>();

        assertNull(new RoundRobinStrategy().select(emptyNodes, task, instance));
        assertNull(new LeastLoadStrategy().select(emptyNodes, task, instance));
        assertNull(new ConsistentHashStrategy().select(emptyNodes, task, instance));
        assertNull(new RandomStrategy().select(emptyNodes, task, instance));
        assertNull(new WeightedRoundRobinStrategy().select(emptyNodes, task, instance));
    }

    @Test
    public void testAllStrategiesHaveUniqueNames() {
        List<LoadBalanceStrategy> strategies = List.of(
                new RoundRobinStrategy(),
                new LeastLoadStrategy(),
                new ConsistentHashStrategy(),
                new RandomStrategy(),
                new WeightedRoundRobinStrategy()
        );

        long distinctNames = strategies.stream()
                .map(LoadBalanceStrategy::getName)
                .distinct()
                .count();

        assertEquals(strategies.size(), distinctNames,
                "All strategies should have unique names");
    }
}
