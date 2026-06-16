package com.distributed.scheduler.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import com.distributed.scheduler.enums.TaskStatus;
import lombok.Data;

import java.time.LocalDateTime;

@Data
@TableName("task_instance")
public class TaskInstance {

    @TableId(type = IdType.AUTO)
    private Long id;

    private String instanceId;

    private Long taskId;

    private String taskKey;

    private String taskParams;

    private TaskStatus status;

    private Integer retryCount = 0;

    private Integer maxRetryCount;

    private String executorNode;

    private LocalDateTime scheduledFireTime;

    private LocalDateTime actualFireTime;

    private LocalDateTime finishTime;

    private Long executionCost;

    private String result;

    private String errorMessage;

    private Integer progress = 0;

    private LocalDateTime createTime;

    private LocalDateTime updateTime;
}
