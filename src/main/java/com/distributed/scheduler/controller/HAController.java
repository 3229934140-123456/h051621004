package com.distributed.scheduler.controller;

import com.distributed.scheduler.common.Result;
import com.distributed.scheduler.ha.NodeFailureDetector;
import com.distributed.scheduler.ha.TaskFailoverManager;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

@RestController
@RequestMapping("/api/ha")
@RequiredArgsConstructor
public class HAController {

    private final NodeFailureDetector failureDetector;
    private final TaskFailoverManager failoverManager;

    @GetMapping("/status")
    public Result<Map<String, Object>> getHAStatus() {
        Map<String, Object> status = new HashMap<>();
        status.put("suspectedNodes", failureDetector.getSuspectedNodes());
        status.put("failureTimestamps", failureDetector.getFailureTimestamps());
        status.put("deadLetterQueueSize", failoverManager.getDeadLetterQueueSize());
        return Result.success(status);
    }

    @PostMapping("/failover/{nodeId}")
    public Result<Boolean> triggerFailover(@PathVariable String nodeId) {
        return Result.success(failoverManager.triggerManualFailover(nodeId));
    }

    @PostMapping("/rebalance")
    public Result<Void> rebalanceTasks() {
        failoverManager.reassignAllTasks();
        return Result.success();
    }

    @GetMapping("/dead-letter/size")
    public Result<String> getDeadLetterQueueSize() {
        return Result.success(failoverManager.getDeadLetterQueueSize());
    }

    @PostMapping("/dead-letter/retry/{instanceId}")
    public Result<Boolean> retryDeadLetterTask(@PathVariable String instanceId) {
        return Result.success(failoverManager.retryDeadLetterTask(instanceId));
    }

    @GetMapping("/suspected-nodes")
    public Result<Set<String>> getSuspectedNodes() {
        return Result.success(failureDetector.getSuspectedNodes());
    }
}
