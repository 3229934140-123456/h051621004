package com.distributed.scheduler.coordinator;

import com.distributed.scheduler.common.RedisKey;
import com.distributed.scheduler.config.SchedulerConfig;
import com.distributed.scheduler.entity.SchedulerNode;
import com.distributed.scheduler.enums.NodeRole;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.LocalDateTime;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Slf4j
@Service
@RequiredArgsConstructor
public class LeaderElection {

    private final RedissonClient redissonClient;
    private final RedisTemplate<String, Object> redisTemplate;
    private final SchedulerConfig schedulerConfig;
    private final NodeRegistry nodeRegistry;

    private volatile boolean isLeader = false;
    private volatile String currentLeaderId;
    private RLock leaderLock;

    @PostConstruct
    public void init() {
        nodeRegistry.register();
        leaderLock = redissonClient.getLock(RedisKey.LEADER_ELECTION);

        if (schedulerConfig.getNode().getRole() != NodeRole.EXECUTOR) {
            tryElectLeader();
        }
    }

    @Scheduled(fixedDelayString = "${scheduler.election.heartbeat-interval:10000}")
    public void electionHeartbeat() {
        if (schedulerConfig.getNode().getRole() == NodeRole.EXECUTOR) {
            refreshLeaderInfo();
            return;
        }

        if (isLeader) {
            renewLease();
        } else {
            tryElectLeader();
        }

        refreshLeaderInfo();
    }

    private void tryElectLeader() {
        try {
            long leaseTime = schedulerConfig.getElection().getLeaderLeaseTime();
            boolean acquired = leaderLock.tryLock(0, leaseTime, TimeUnit.MILLISECONDS);

            if (acquired) {
                becomeLeader();
            } else {
                isLeader = false;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("Interrupted during leader election", e);
        } catch (Exception e) {
            log.error("Error during leader election", e);
        }
    }

    private void becomeLeader() {
        if (!isLeader) {
            isLeader = true;
            SchedulerNode localNode = nodeRegistry.getLocalNode();
            if (localNode != null) {
                localNode.setLeader(true);
                currentLeaderId = localNode.getNodeId();

                Map<String, Object> leaderInfo = Map.of(
                        "nodeId", localNode.getNodeId(),
                        "host", localNode.getHost(),
                        "port", localNode.getPort(),
                        "electedTime", LocalDateTime.now().toString()
                );
                redisTemplate.opsForValue().set(RedisKey.LEADER_INFO, leaderInfo);

                log.info("Node {} became leader", localNode.getNodeId());

                onLeaderElected();
            }
        }
    }

    private void renewLease() {
        try {
            if (leaderLock.isHeldByCurrentThread()) {
                leaderLock.expire(schedulerConfig.getElection().getLeaderLeaseTime(), TimeUnit.MILLISECONDS);
            } else {
                log.warn("Leader lock expired, attempting re-election");
                isLeader = false;
                tryElectLeader();
            }
        } catch (Exception e) {
            log.error("Failed to renew leader lease", e);
            isLeader = false;
        }
    }

    private void refreshLeaderInfo() {
        try {
            Map<String, Object> leaderInfo = (Map<String, Object>) redisTemplate.opsForValue().get(RedisKey.LEADER_INFO);
            if (leaderInfo != null) {
                currentLeaderId = (String) leaderInfo.get("nodeId");
            }
        } catch (Exception e) {
            log.debug("Failed to refresh leader info", e);
        }
    }

    private void onLeaderElected() {
        try {
            redistributeTasks();
        } catch (Exception e) {
            log.error("Error during task redistribution after leader election", e);
        }
    }

    private void redistributeTasks() {
        log.info("Leader redistributing tasks among scheduler nodes");
    }

    public boolean isLeader() {
        return isLeader;
    }

    public String getCurrentLeaderId() {
        return currentLeaderId;
    }

    @PreDestroy
    public void destroy() {
        if (isLeader && leaderLock.isHeldByCurrentThread()) {
            try {
                leaderLock.unlock();
                redisTemplate.delete(RedisKey.LEADER_INFO);
                log.info("Leader {} stepped down", schedulerConfig.getNode().getNodeId());
            } catch (Exception e) {
                log.error("Error releasing leader lock", e);
            }
        }
        nodeRegistry.unregister();
    }
}
