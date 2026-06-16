package com.distributed.scheduler.dispatch;

import com.distributed.scheduler.entity.SchedulerNode;
import com.distributed.scheduler.entity.TaskDefinition;
import com.distributed.scheduler.entity.TaskInstance;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

@Slf4j
@Component
public class WeightedRoundRobinStrategy implements LoadBalanceStrategy {

    private final Map<String, AtomicInteger> currentWeights = new HashMap<>();

    @Override
    public String getName() {
        return "WEIGHTED_ROUND_ROBIN";
    }

    @Override
    public SchedulerNode select(List<SchedulerNode> availableNodes, TaskDefinition task, TaskInstance instance) {
        if (availableNodes == null || availableNodes.isEmpty()) {
            return null;
        }

        int totalWeight = 0;
        int maxCurrentWeight = Integer.MIN_VALUE;
        SchedulerNode selectedNode = null;

        for (SchedulerNode node : availableNodes) {
            int weight = node.getWeight() != null ? node.getWeight() : 1;
            int currentWeight = currentWeights.computeIfAbsent(node.getNodeId(), k -> new AtomicInteger(0)).addAndGet(weight);
            totalWeight += weight;

            if (currentWeight > maxCurrentWeight) {
                maxCurrentWeight = currentWeight;
                selectedNode = node;
            }
        }

        if (selectedNode != null) {
            currentWeights.get(selectedNode.getNodeId()).addAndGet(-totalWeight);
        }

        return selectedNode;
    }
}
