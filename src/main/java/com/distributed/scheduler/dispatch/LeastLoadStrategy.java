package com.distributed.scheduler.dispatch;

import com.distributed.scheduler.entity.SchedulerNode;
import com.distributed.scheduler.entity.TaskDefinition;
import com.distributed.scheduler.entity.TaskInstance;
import org.springframework.stereotype.Component;

import java.util.Comparator;
import java.util.List;

@Component
public class LeastLoadStrategy implements LoadBalanceStrategy {

    @Override
    public String getName() {
        return "LEAST_LOAD";
    }

    @Override
    public SchedulerNode select(List<SchedulerNode> availableNodes, TaskDefinition task, TaskInstance instance) {
        if (availableNodes == null || availableNodes.isEmpty()) {
            return null;
        }

        return availableNodes.stream()
                .min(Comparator.comparingDouble(SchedulerNode::getLoadRatio)
                        .thenComparing(SchedulerNode::getCurrentLoad))
                .orElse(null);
    }
}
