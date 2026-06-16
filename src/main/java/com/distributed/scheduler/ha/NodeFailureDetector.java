package com.distributed.scheduler.ha;

import com.distributed.scheduler.common.RedisKey;
import com.distributed.scheduler.config.SchedulerConfig;
import com.distributed.scheduler.coordinator.LeaderElection;
import com.distributed.scheduler.coordinator.NodeRegistry;
import com.distributed.scheduler.coordinator.TaskSharding;
import com.distributed.scheduler.entity.SchedulerNode;
import com.distributed.scheduler.entity.TaskInstance;
import com.distributed.scheduler.enums.NodeStatus;
import com.distributed.scheduler.enums.TaskStatus;
import com.distributed.scheduler.mapper.TaskInstanceMapper;
import com.distributed.scheduler.tracking.TaskTracker;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

@Slf4j
@Service
@RequiredArgsConstructor
public class NodeFailureDetector {

    private final NodeRegistry nodeRegistry;
    private final LeaderElection leaderElection;
    private final TaskSharding taskSharding;
    private final TaskInstanceMapper taskInstanceMapper;
    private final RedisTemplate<String, Object> redisTemplate;
    private final SchedulerConfig schedulerConfig;

    private final Set<String> suspectedNodes = ConcurrentHashMap.newKeySet();
    private final Map<String, Long> failureTimestamps = new ConcurrentHashMap<>();

    @Scheduled(fixedDelay = 5000)
    public void detectNodeFailures() {
        if (!leaderElection.isLeader()) {
            return;
        }

        try {
            List<SchedulerNode> allNodes = nodeRegistry.getAllNodes();
            long now = System.currentTimeMillis();
            long heartbeatTimeout = schedulerConfig.getElection().getLeaderLeaseTime() * 2;

            for (SchedulerNode node : allNodes) {
                if (node.getStatus() != NodeStatus.ONLINE) {
                    continue;
                }

                Long lastHeartbeat = (Long) redisTemplate.opsForValue()
                        .get(RedisKey.getNodeHeartbeatKey(node.getNodeId()));

                if (lastHeartbeat == null) {
                    handleMissingHeartbeat(node, now);
                } else if (now - lastHeartbeat > heartbeatTimeout) {
                    handleHeartbeatTimeout(node, now, lastHeartbeat);
                } else {
                    suspectedNodes.remove(node.getNodeId());
                    failureTimestamps.remove(node.getNodeId());
                }
            }

            checkAndConfirmFailures();

        } catch (Exception e) {
            log.error("Error detecting node failures", e);
        }
    }

    private void handleMissingHeartbeat(SchedulerNode node, long now) {
        log.warn("No heartbeat found for node: {}", node.getNodeId());
        suspectedNodes.add(node.getNodeId());
        if (!failureTimestamps.containsKey(node.getNodeId())) {
            failureTimestamps.put(node.getNodeId(), now);
        }
    }

    private void handleHeartbeatTimeout(SchedulerNode node, long now, long lastHeartbeat) {
        long elapsed = now - lastHeartbeat;
        log.warn("Heartbeat timeout for node: {}, elapsed: {}ms", node.getNodeId(), elapsed);
        suspectedNodes.add(node.getNodeId());
        if (!failureTimestamps.containsKey(node.getNodeId())) {
            failureTimestamps.put(node.getNodeId(), now);
        }
    }

    private void checkAndConfirmFailures() {
        long failoverTimeout = schedulerConfig.getElection().getFailoverTimeout();
        long now = System.currentTimeMillis();

        Iterator<String> iterator = suspectedNodes.iterator();
        while (iterator.hasNext()) {
            String nodeId = iterator.next();
            Long failureTime = failureTimestamps.get(nodeId);

            if (failureTime != null && (now - failureTime) > failoverTimeout) {
                log.error("Confirmed failure of node: {} after {}ms", nodeId, now - failureTime);
                handleNodeFailure(nodeId);
                iterator.remove();
                failureTimestamps.remove(nodeId);
            }
        }
    }

    private void handleNodeFailure(String failedNodeId) {
        log.info("Starting failover for failed node: {}", failedNodeId);

        try {
            SchedulerNode failedNode = nodeRegistry.getNode(failedNodeId);
            if (failedNode == null) {
                log.warn("Failed node {} not found in registry", failedNodeId);
                return;
            }

            failoverRunningTasks(failedNodeId);

            if (failedNode.getRole() != null) {
                switch (failedNode.getRole()) {
                    case SCHEDULER:
                    case ALL:
                        failoverScheduledTasks(failedNodeId);
                        break;
                    case EXECUTOR:
                        break;
                }
            }

            taskSharding.handleNodeFailure(failedNodeId);

            notifyNodeFailure(failedNode);

            log.info("Failover completed for node: {}", failedNodeId);

        } catch (Exception e) {
            log.error("Error during failover for node: {}", failedNodeId, e);
        }
    }

    private void failoverRunningTasks(String failedNodeId) {
        log.info("Failing over running tasks from node: {}", failedNodeId);

        try {
            List<TaskInstance> runningInstances = taskInstanceMapper.selectList(
                    new com.baomidou.mybatisplus.core.conditions.query.QueryWrapper<TaskInstance>()
                            .eq("executor_node", failedNodeId)
                            .eq("status", TaskStatus.RUNNING)
            );

            for (TaskInstance instance : runningInstances) {
                log.warn("Rescheduling task instance {} from failed node {}",
                        instance.getInstanceId(), failedNodeId);

                instance.setStatus(TaskStatus.FAILED);
                instance.setErrorMessage("Executor node failed: " + failedNodeId);
                instance.setFinishTime(LocalDateTime.now());
                taskInstanceMapper.updateById(instance);

                if (instance.getRetryCount() < instance.getMaxRetryCount()) {
                    TaskInstance retryInstance = new TaskInstance();
                    retryInstance.setInstanceId(instance.getInstanceId());
                    retryInstance.setTaskId(instance.getTaskId());
                    retryInstance.setTaskKey(instance.getTaskKey());
                    retryInstance.setTaskParams(instance.getTaskParams());
                    retryInstance.setRetryCount(instance.getRetryCount() + 1);
                    retryInstance.setMaxRetryCount(instance.getMaxRetryCount());
                    retryInstance.setScheduledFireTime(LocalDateTime.now());
                    retryInstance.setCreateTime(LocalDateTime.now());
                    retryInstance.setUpdateTime(LocalDateTime.now());
                    retryInstance.setStatus(TaskStatus.PENDING);

                    redisTemplate.opsForList().leftPush(RedisKey.TASK_DISPATCH_QUEUE, retryInstance);

                    log.info("Rescheduled task instance {} for retry", instance.getInstanceId());
                } else {
                    log.warn("Task instance {} exhausted retries, moving to dead letter queue",
                            instance.getInstanceId());
                    redisTemplate.opsForList().leftPush(RedisKey.DEAD_LETTER_QUEUE, instance);
                }
            }

            log.info("Rescheduled {} running tasks from failed node {}", runningInstances.size(), failedNodeId);

        } catch (Exception e) {
            log.error("Error failing over running tasks from node: {}", failedNodeId, e);
        }
    }

    private void failoverScheduledTasks(String failedNodeId) {
        log.info("Failing over scheduled tasks from node: {}", failedNodeId);

        try {
            taskSharding.handleNodeFailure(failedNodeId);
        } catch (Exception e) {
            log.error("Error failing over scheduled tasks from node: {}", failedNodeId, e);
        }
    }

    private void notifyNodeFailure(SchedulerNode failedNode) {
        log.error("NODE FAILURE ALERT - Node: {} at {}:{} has failed",
                failedNode.getNodeId(), failedNode.getHost(), failedNode.getPort());
    }

    public Set<String> getSuspectedNodes() {
        return Collections.unmodifiableSet(suspectedNodes);
    }

    public Map<String, Long> getFailureTimestamps() {
        return Collections.unmodifiableMap(failureTimestamps);
    }
}
