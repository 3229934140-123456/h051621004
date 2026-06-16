package com.distributed.scheduler.coordinator;

import com.distributed.scheduler.common.RedisKey;
import com.distributed.scheduler.config.SchedulerConfig;
import com.distributed.scheduler.entity.SchedulerNode;
import com.distributed.scheduler.enums.NodeRole;
import com.distributed.scheduler.enums.NodeStatus;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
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
public class NodeRegistry {

    private final RedisTemplate<String, Object> redisTemplate;
    private final SchedulerConfig schedulerConfig;
    private final ObjectMapper objectMapper;

    private final Map<String, SchedulerNode> localNodeCache = new ConcurrentHashMap<>();
    private volatile SchedulerNode localNode;

    public void register() {
        SchedulerConfig.NodeConfig nodeConfig = schedulerConfig.getNode();
        localNode = new SchedulerNode();
        localNode.setNodeId(nodeConfig.getNodeId());
        localNode.setHost(nodeConfig.getHost());
        localNode.setPort(nodeConfig.getPort());
        localNode.setRole(nodeConfig.getRole());
        localNode.setStatus(NodeStatus.ONLINE);
        localNode.setWeight(nodeConfig.getWeight());
        localNode.setTags(nodeConfig.getTags());
        localNode.setRegisterTime(LocalDateTime.now());
        localNode.setLastHeartbeatTime(LocalDateTime.now());

        try {
            String nodeJson = objectMapper.writeValueAsString(localNode);
            redisTemplate.opsForHash().put(RedisKey.NODE_REGISTRY, localNode.getNodeId(), nodeJson);
            redisTemplate.expire(RedisKey.getNodeHeartbeatKey(localNode.getNodeId()),
                    schedulerConfig.getElection().getLeaderLeaseTime() * 2,
                    java.util.concurrent.TimeUnit.MILLISECONDS);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Failed to serialize node info", e);
        }

        localNodeCache.put(localNode.getNodeId(), localNode);
        log.info("Node registered: {} at {}:{}", localNode.getNodeId(), localNode.getHost(), localNode.getPort());
    }

    @Scheduled(fixedDelayString = "${scheduler.election.heartbeat-interval:10000}")
    public void heartbeat() {
        if (localNode == null) {
            register();
            return;
        }

        try {
            localNode.setLastHeartbeatTime(LocalDateTime.now());
            String nodeJson = objectMapper.writeValueAsString(localNode);
            redisTemplate.opsForHash().put(RedisKey.NODE_REGISTRY, localNode.getNodeId(), nodeJson);
            redisTemplate.opsForValue().set(RedisKey.getNodeHeartbeatKey(localNode.getNodeId()),
                    System.currentTimeMillis(),
                    schedulerConfig.getElection().getLeaderLeaseTime() * 2,
                    java.util.concurrent.TimeUnit.MILLISECONDS);

            updateNodeLoad();
            refreshNodeCache();
        } catch (Exception e) {
            log.error("Failed to send heartbeat", e);
        }
    }

    private void updateNodeLoad() {
        Integer load = (Integer) redisTemplate.opsForValue().get(RedisKey.getNodeLoadKey(localNode.getNodeId()));
        if (load != null) {
            localNode.setCurrentLoad(load);
        }
    }

    private void refreshNodeCache() {
        Map<Object, Object> entries = redisTemplate.opsForHash().entries(RedisKey.NODE_REGISTRY);
        long now = System.currentTimeMillis();
        long timeout = schedulerConfig.getElection().getFailoverTimeout();

        for (Map.Entry<Object, Object> entry : entries.entrySet()) {
            String nodeId = (String) entry.getKey();
            try {
                SchedulerNode node = objectMapper.readValue((String) entry.getValue(), SchedulerNode.class);
                Long lastHeartbeat = (Long) redisTemplate.opsForValue().get(RedisKey.getNodeHeartbeatKey(nodeId));

                if (lastHeartbeat == null || (now - lastHeartbeat) > timeout) {
                    node.setStatus(NodeStatus.OFFLINE);
                    redisTemplate.opsForHash().delete(RedisKey.NODE_REGISTRY, nodeId);
                    localNodeCache.remove(nodeId);
                    log.warn("Node {} timed out and removed from registry", nodeId);
                } else {
                    localNodeCache.put(nodeId, node);
                }
            } catch (Exception e) {
                log.error("Failed to parse node info for: {}", nodeId, e);
                redisTemplate.opsForHash().delete(RedisKey.NODE_REGISTRY, nodeId);
                localNodeCache.remove(nodeId);
            }
        }
    }

    public List<SchedulerNode> getAllNodes() {
        refreshNodeCache();
        return new ArrayList<>(localNodeCache.values());
    }

    public List<SchedulerNode> getOnlineNodes() {
        return getAllNodes().stream()
                .filter(node -> node.getStatus() == NodeStatus.ONLINE)
                .collect(Collectors.toList());
    }

    public List<SchedulerNode> getExecutorNodes() {
        return getOnlineNodes().stream()
                .filter(node -> node.getRole() == NodeRole.EXECUTOR || node.getRole() == NodeRole.ALL)
                .collect(Collectors.toList());
    }

    public List<SchedulerNode> getSchedulerNodes() {
        return getOnlineNodes().stream()
                .filter(node -> node.getRole() == NodeRole.SCHEDULER || node.getRole() == NodeRole.ALL)
                .collect(Collectors.toList());
    }

    public SchedulerNode getLocalNode() {
        return localNode;
    }

    public SchedulerNode getNode(String nodeId) {
        refreshNodeCache();
        return localNodeCache.get(nodeId);
    }

    public void updateNodeLoad(String nodeId, int load) {
        redisTemplate.opsForValue().set(RedisKey.getNodeLoadKey(nodeId), load);
        SchedulerNode node = localNodeCache.get(nodeId);
        if (node != null) {
            node.setCurrentLoad(load);
        }
    }

    public void incrementNodeLoad(String nodeId) {
        redisTemplate.opsForValue().increment(RedisKey.getNodeLoadKey(nodeId));
    }

    public void decrementNodeLoad(String nodeId) {
        redisTemplate.opsForValue().decrement(RedisKey.getNodeLoadKey(nodeId));
    }

    public void unregister() {
        if (localNode != null) {
            redisTemplate.opsForHash().delete(RedisKey.NODE_REGISTRY, localNode.getNodeId());
            redisTemplate.delete(RedisKey.getNodeHeartbeatKey(localNode.getNodeId()));
            redisTemplate.delete(RedisKey.getNodeLoadKey(localNode.getNodeId()));
            localNodeCache.remove(localNode.getNodeId());
            log.info("Node unregistered: {}", localNode.getNodeId());
        }
    }
}
