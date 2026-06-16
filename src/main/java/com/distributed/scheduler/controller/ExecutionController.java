package com.distributed.scheduler.controller;

import com.distributed.scheduler.common.Result;
import com.distributed.scheduler.entity.TaskInstance;
import com.distributed.scheduler.tracking.TaskTracker;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/execution")
@RequiredArgsConstructor
public class ExecutionController {

    private final TaskTracker taskTracker;

    @GetMapping("/instances/{instanceId}")
    public Result<TaskInstance> getInstance(@PathVariable String instanceId) {
        return Result.success(taskTracker.getTaskInstance(instanceId));
    }

    @GetMapping("/tasks/{taskId}/instances")
    public Result<List<TaskInstance>> getTaskInstances(
            @PathVariable Long taskId,
            @RequestParam(defaultValue = "20") int limit) {
        return Result.success(taskTracker.getTaskInstances(taskId, limit));
    }
}
