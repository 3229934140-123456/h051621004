package com.distributed.scheduler.dispatch;

import com.distributed.scheduler.entity.SchedulerNode;
import com.distributed.scheduler.entity.TaskDefinition;
import com.distributed.scheduler.entity.TaskInstance;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Random;

@Component
public class RandomStrategy implements LoadBalanceStrategy {

    private final Random random = new Random();

    @Override
    public String getName() {
        return "RANDOM";
    }

    @Override
    public SchedulerNode select(List<SchedulerNode> availableNodes, TaskDefinition task, TaskInstance instance) {
        if (availableNodes == null || availableNodes.isEmpty()) {
            return null;
        }
        int index = random.nextInt(availableNodes.size());
        return availableNodes.get(index);
    }
}
