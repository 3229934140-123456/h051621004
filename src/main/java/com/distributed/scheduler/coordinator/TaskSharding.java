package com.distributed.scheduler.coordinator;

import com.distributed.scheduler.common.RedisKey;
import com.distributed.scheduler.config.SchedulerConfig;
import com.distributed.scheduler.entity.SchedulerNode;
import com.distributed.scheduler.entity.TaskDefinition;
import com.distributed.scheduler.enums.NodeRole;
import com.distributed.scheduler.task.TaskDefinitionService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import jakarta.annotation.PostConstruct;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

@Slf4j
@Service
@RequiredArgsConstructor
public class TaskSharding {

    private final TaskDefinitionService taskDefinitionService;
    private final NodeRegistry nodeRegistry;
    private final LeaderElection leaderElection;
    private final RedisTemplate<String, Object> redisTemplate;
    private final SchedulerConfig schedulerConfig;

    private final SortedMap<Integer, String> consistentHashRing = new TreeMap<>();
    private final int VIRTUAL_NODE_COUNT = 160;

    private final Map<String, Set<String>> nodeTaskMap = new ConcurrentHashMap<>();

    @PostConstruct
    public void init() {
        rebuildHashRing();
    }

    @Scheduled(fixedDelay = 60000)
    public void checkAndRebalance() {
        if (!leaderElection.isLeader()) {
            return;
        }

        List<SchedulerNode> schedulerNodes = getSchedulerNodes();
        int currentRingSize = consistentHashRing.size() / VIRTUAL_NODE_COUNT;

        if (currentRingSize != schedulerNodes.size()) {
            log.info("Node count changed from {} to {}, rebalancing tasks", currentRingSize, schedulerNodes.size());
            rebuildHashRing();
            rebalanceTasks();
        }
    }

    public void rebuildHashRing() {
        consistentHashRing.clear();
        List<SchedulerNode> schedulerNodes = getSchedulerNodes();

        for (SchedulerNode node : schedulerNodes) {
            for (int i = 0; i < VIRTUAL_NODE_COUNT; i++) {
                String virtualNodeKey = node.getNodeId() + "-" + i;
                int hash = getHash(virtualNodeKey);
                consistentHashRing.put(hash, node.getNodeId());
            }
        }

        log.info("Rebuilt consistent hash ring with {} nodes, {} virtual nodes",
                schedulerNodes.size(), consistentHashRing.size());
    }

    public String getTaskOwner(String taskKey) {
        if (consistentHashRing.isEmpty()) {
            return null;
        }

        int hash = getHash(taskKey);

        if (!consistentHashRing.containsKey(hash)) {
            SortedMap<Integer, String> tailMap = consistentHashRing.tailMap(hash);
            if (tailMap.isEmpty()) {
                hash = consistentHashRing.firstKey();
            } else {
                hash = tailMap.firstKey();
            }
        }

        return consistentHashRing.get(hash);
    }

    public void assignTaskToOwner(TaskDefinition task) {
        String ownerNode = getTaskOwner(task.getTaskKey());
        if (ownerNode != null) {
            taskDefinitionService.assignTaskOwner(task.getTaskKey(), ownerNode);
            nodeTaskMap.computeIfAbsent(ownerNode, k -> ConcurrentHashMap.newKeySet()).add(task.getTaskKey());
            redisTemplate.opsForValue().set(RedisKey.getTaskOwnershipKey(task.getTaskKey()), ownerNode);
            log.debug("Assigned task {} to node {}", task.getTaskKey(), ownerNode);
        }
    }

    public void rebalanceTasks() {
        List<TaskDefinition> allTasks = taskDefinitionService.findAllScheduledTasks();
        Set<String> orphanedTasks = new HashSet<>();

        for (TaskDefinition task : allTasks) {
            String currentOwner = task.getOwnerNode();
            String newOwner = getTaskOwner(task.getTaskKey());

            if (newOwner == null) {
                continue;
            }

            if (currentOwner == null || !currentOwner.equals(newOwner)) {
                taskDefinitionService.assignTaskOwner(task.getTaskKey(), newOwner);
                orphanedTasks.add(task.getTaskKey());
                log.info("Rebalanced task {} from {} to {}", task.getTaskKey(), currentOwner, newOwner);
            }

            nodeTaskMap.computeIfAbsent(newOwner, k -> ConcurrentHashMap.newKeySet()).add(task.getTaskKey());
        }

        cleanupOldAssignments();
        log.info("Task rebalancing complete, {} tasks reassigned", orphanedTasks.size());
    }

    private void cleanupOldAssignments() {
        Set<String> activeNodes = getSchedulerNodes().stream()
                .map(SchedulerNode::getNodeId)
                .collect(Collectors.toSet());

        nodeTaskMap.keySet().removeIf(nodeId -> !activeNodes.contains(nodeId));
    }

    public List<String> getTasksForNode(String nodeId) {
        Set<String> tasks = nodeTaskMap.get(nodeId);
        return tasks != null ? new ArrayList<>(tasks) : new ArrayList<>();
    }

    public void handleNodeFailure(String failedNodeId) {
        log.warn("Handling failure of node: {}", failedNodeId);

        Set<String> orphanedTasks = nodeTaskMap.remove(failedNodeId);
        if (orphanedTasks != null) {
            for (String taskKey : orphanedTasks) {
                TaskDefinition task = taskDefinitionService.getTaskByKey(taskKey);
                if (task != null) {
                    assignTaskToOwner(task);
                    log.info("Reassigned orphaned task {} from failed node {}", taskKey, failedNodeId);
                }
                redisTemplate.delete(RedisKey.getTaskOwnershipKey(taskKey));
            }
        }

        rebuildHashRing();
        rebalanceTasks();
    }

    private List<SchedulerNode> getSchedulerNodes() {
        return nodeRegistry.getOnlineNodes().stream()
                .filter(node -> node.getRole() == NodeRole.SCHEDULER || node.getRole() == NodeRole.ALL)
                .collect(Collectors.toList());
    }

    private int getHash(String key) {
        int h = 0;
        for (int i = 0; i < key.length(); i++) {
            h = 31 * h + key.charAt(i);
        }
        return Math.abs(h);
    }

    public int getShardCount() {
        return consistentHashRing.size() / VIRTUAL_NODE_COUNT;
    }

    public SortedMap<Integer, String> getConsistentHashRing() {
        return Collections.unmodifiableSortedMap(consistentHashRing);
    }
}
