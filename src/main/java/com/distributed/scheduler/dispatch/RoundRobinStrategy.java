package com.distributed.scheduler.dispatch;

import com.distributed.scheduler.entity.SchedulerNode;
import com.distributed.scheduler.entity.TaskDefinition;
import com.distributed.scheduler.entity.TaskInstance;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

@Component
public class RoundRobinStrategy implements LoadBalanceStrategy {

    private final AtomicInteger counter = new AtomicInteger(0);

    @Override
    public String getName() {
        return "ROUND_ROBIN";
    }

    @Override
    public SchedulerNode select(List<SchedulerNode> availableNodes, TaskDefinition task, TaskInstance instance) {
        if (availableNodes == null || availableNodes.isEmpty()) {
            return null;
        }
        int index = counter.getAndIncrement() % availableNodes.size();
        return availableNodes.get(Math.abs(index));
    }
}
