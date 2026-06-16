package com.distributed.scheduler.controller;

import com.baomidou.mybatisplus.core.metadata.IPage;
import com.distributed.scheduler.common.Result;
import com.distributed.scheduler.entity.TaskDefinition;
import com.distributed.scheduler.entity.TaskInstance;
import com.distributed.scheduler.enums.TaskStatus;
import com.distributed.scheduler.mapper.TaskInstanceMapper;
import com.distributed.scheduler.task.CronExpressionParser;
import com.distributed.scheduler.task.TaskDefinitionService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/tasks")
@RequiredArgsConstructor
public class TaskController {

    private final TaskDefinitionService taskDefinitionService;
    private final TaskInstanceMapper taskInstanceMapper;

    @PostMapping
    public Result<TaskDefinition> createTask(@RequestBody TaskDefinition task) {
        return Result.success(taskDefinitionService.createTask(task));
    }

    @PutMapping("/{id}")
    public Result<TaskDefinition> updateTask(@PathVariable Long id, @RequestBody TaskDefinition task) {
        task.setId(id);
        return Result.success(taskDefinitionService.updateTask(task));
    }

    @DeleteMapping("/{id}")
    public Result<Void> deleteTask(@PathVariable Long id) {
        taskDefinitionService.deleteTask(id);
        return Result.success();
    }

    @GetMapping("/{id}")
    public Result<TaskDefinition> getTask(@PathVariable Long id) {
        return Result.success(taskDefinitionService.getTask(id));
    }

    @GetMapping("/key/{taskKey}")
    public Result<TaskDefinition> getTaskByKey(@PathVariable String taskKey) {
        return Result.success(taskDefinitionService.getTaskByKey(taskKey));
    }

    @GetMapping
    public Result<IPage<TaskDefinition>> listTasks(
            @RequestParam(defaultValue = "1") int page,
            @RequestParam(defaultValue = "10") int size,
            @RequestParam(required = false) String keyword,
            @RequestParam(required = false) TaskStatus status) {
        return Result.success(taskDefinitionService.listTasks(page, size, keyword, status));
    }

    @PostMapping("/{id}/pause")
    public Result<TaskDefinition> pauseTask(@PathVariable Long id) {
        return Result.success(taskDefinitionService.pauseTask(id));
    }

    @PostMapping("/{id}/resume")
    public Result<TaskDefinition> resumeTask(@PathVariable Long id) {
        return Result.success(taskDefinitionService.resumeTask(id));
    }

    @PostMapping("/{id}/trigger")
    public Result<TaskDefinition> triggerTask(@PathVariable Long id) {
        return Result.success(taskDefinitionService.triggerTaskNow(id));
    }

    @GetMapping("/cron/validate")
    public Result<Map<String, Object>> validateCron(@RequestParam String expression) {
        Map<String, Object> result = new HashMap<>();
        boolean valid = CronExpressionParser.isValidExpression(expression);
        result.put("valid", valid);
        if (valid) {
            try {
                List<LocalDateTime> nextTimes = taskDefinitionService.getNextFireTimes(expression, 5);
                result.put("nextFireTimes", nextTimes);
            } catch (Exception e) {
                result.put("error", e.getMessage());
            }
        }
        return Result.success(result);
    }

    @GetMapping("/{id}/instances")
    public Result<List<TaskInstance>> getTaskInstances(
            @PathVariable Long id,
            @RequestParam(defaultValue = "20") int limit) {
        return Result.success(taskInstanceMapper.findRecentInstances(id, limit));
    }

    @GetMapping("/instances/{instanceId}")
    public Result<TaskInstance> getTaskInstance(@PathVariable String instanceId) {
        return Result.success(taskInstanceMapper.findByInstanceId(instanceId));
    }
}
