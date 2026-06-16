package com.distributed.scheduler.dispatch;

import com.distributed.scheduler.entity.SchedulerNode;
import com.distributed.scheduler.entity.TaskDefinition;
import com.distributed.scheduler.entity.TaskInstance;

import java.util.List;

public interface LoadBalanceStrategy {

    String getName();

    SchedulerNode select(List<SchedulerNode> availableNodes, TaskDefinition task, TaskInstance instance);
}
