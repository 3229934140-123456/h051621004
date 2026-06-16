package com.distributed.scheduler.controller;

import com.distributed.scheduler.common.Result;
import com.distributed.scheduler.coordinator.LeaderElection;
import com.distributed.scheduler.coordinator.NodeRegistry;
import com.distributed.scheduler.mapper.TaskDefinitionMapper;
import com.distributed.scheduler.mapper.TaskInstanceMapper;
import com.distributed.scheduler.schedule.TaskScheduler;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.HashMap;
import java.util.Map;

@RestController
@RequestMapping("/api/dashboard")
@RequiredArgsConstructor
public class DashboardController {

    private final TaskDefinitionMapper taskDefinitionMapper;
    private final TaskInstanceMapper taskInstanceMapper;
    private final NodeRegistry nodeRegistry;
    private final LeaderElection leaderElection;
    private final TaskScheduler taskScheduler;

    @GetMapping("/stats")
    public Result<Map<String, Object>> getStats() {
        Map<String, Object> stats = new HashMap<>();

        stats.put("totalTasks", taskDefinitionMapper.selectCount(null));
        stats.put("activeTasks", taskDefinitionMapper.selectCount(
                new com.baomidou.mybatisplus.core.conditions.query.QueryWrapper<>()
                        .eq("status", "PENDING")
        ));
        stats.put("pausedTasks", taskDefinitionMapper.selectCount(
                new com.baomidou.mybatisplus.core.conditions.query.QueryWrapper<>()
                        .eq("status", "PAUSED")
        ));

        stats.put("totalInstances", taskInstanceMapper.selectCount(null));
        stats.put("runningInstances", taskInstanceMapper.selectCount(
                new com.baomidou.mybatisplus.core.conditions.query.QueryWrapper<>()
                        .eq("status", "RUNNING")
        ));
        stats.put("successInstances", taskInstanceMapper.selectCount(
                new com.baomidou.mybatisplus.core.conditions.query.QueryWrapper<>()
                        .eq("status", "SUCCESS")
        ));
        stats.put("failedInstances", taskInstanceMapper.selectCount(
                new com.baomidou.mybatisplus.core.conditions.query.QueryWrapper<>()
                        .eq("status", "FAILED")
        ));
        stats.put("timeoutInstances", taskInstanceMapper.selectCount(
                new com.baomidou.mybatisplus.core.conditions.query.QueryWrapper<>()
                        .eq("status", "TIMEOUT")
        ));

        stats.put("onlineNodes", nodeRegistry.getOnlineNodes().size());
        stats.put("executorNodes", nodeRegistry.getExecutorNodes().size());
        stats.put("schedulerNodes", nodeRegistry.getSchedulerNodes().size());
        stats.put("isLeader", leaderElection.isLeader());
        stats.put("leaderId", leaderElection.getCurrentLeaderId());
        stats.put("scheduledTasks", taskScheduler.getScheduledTaskCount());

        return Result.success(stats);
    }
}
