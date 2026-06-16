package com.distributed.scheduler.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import com.distributed.scheduler.enums.LoadBalanceStrategy;
import com.distributed.scheduler.enums.RetryStrategy;
import com.distributed.scheduler.enums.TaskStatus;
import com.distributed.scheduler.enums.TaskType;
import lombok.Data;

import java.time.LocalDateTime;

@Data
@TableName("task_definition")
public class TaskDefinition {

    @TableId(type = IdType.AUTO)
    private Long id;

    private String taskName;

    private String taskKey;

    private TaskType taskType;

    private String cronExpression;

    private String taskParams;

    private String targetAddress;

    private String executeHandler;

    private TaskStatus status;

    private Integer priority = 5;

    private Long timeout;

    private Integer maxRetryCount;

    private RetryStrategy retryStrategy;

    private LoadBalanceStrategy loadBalanceStrategy;

    private String routerTag;

    private String ownerNode;

    private String description;

    private LocalDateTime lastFireTime;

    private LocalDateTime nextFireTime;

    private LocalDateTime createTime;

    private LocalDateTime updateTime;

    private String createBy;

    private String updateBy;
}
