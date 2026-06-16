package com.distributed.scheduler.controller;

import com.distributed.scheduler.common.Result;
import com.distributed.scheduler.coordinator.LeaderElection;
import com.distributed.scheduler.coordinator.NodeRegistry;
import com.distributed.scheduler.coordinator.TaskSharding;
import com.distributed.scheduler.entity.SchedulerNode;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/nodes")
@RequiredArgsConstructor
public class NodeController {

    private final NodeRegistry nodeRegistry;
    private final LeaderElection leaderElection;
    private final TaskSharding taskSharding;

    @GetMapping
    public Result<List<SchedulerNode>> getAllNodes() {
        return Result.success(nodeRegistry.getAllNodes());
    }

    @GetMapping("/online")
    public Result<List<SchedulerNode>> getOnlineNodes() {
        return Result.success(nodeRegistry.getOnlineNodes());
    }

    @GetMapping("/executors")
    public Result<List<SchedulerNode>> getExecutorNodes() {
        return Result.success(nodeRegistry.getExecutorNodes());
    }

    @GetMapping("/schedulers")
    public Result<List<SchedulerNode>> getSchedulerNodes() {
        return Result.success(nodeRegistry.getSchedulerNodes());
    }

    @GetMapping("/{nodeId}")
    public Result<SchedulerNode> getNode(@PathVariable String nodeId) {
        return Result.success(nodeRegistry.getNode(nodeId));
    }

    @GetMapping("/local")
    public Result<SchedulerNode> getLocalNode() {
        return Result.success(nodeRegistry.getLocalNode());
    }

    @GetMapping("/leader")
    public Result<Map<String, Object>> getLeaderInfo() {
        Map<String, Object> info = new HashMap<>();
        info.put("isLeader", leaderElection.isLeader());
        info.put("currentLeaderId", leaderElection.getCurrentLeaderId());
        info.put("shardCount", taskSharding.getShardCount());
        return Result.success(info);
    }

    @GetMapping("/sharding")
    public Result<Map<String, Object>> getShardingInfo() {
        Map<String, Object> info = new HashMap<>();
        info.put("shardCount", taskSharding.getShardCount());
        info.put("hashRingSize", taskSharding.getConsistentHashRing().size());
        return Result.success(info);
    }

    @GetMapping("/{nodeId}/tasks")
    public Result<List<String>> getNodeTasks(@PathVariable String nodeId) {
        return Result.success(taskSharding.getTasksForNode(nodeId));
    }

    @PostMapping("/rebalance")
    public Result<Void> rebalanceTasks() {
        taskSharding.rebuildHashRing();
        taskSharding.rebalanceTasks();
        return Result.success();
    }
}
