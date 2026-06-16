package com.distributed.scheduler.dispatch;

import com.distributed.scheduler.entity.SchedulerNode;
import com.distributed.scheduler.entity.TaskDefinition;
import com.distributed.scheduler.entity.TaskInstance;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.SortedMap;
import java.util.TreeMap;

@Component
public class ConsistentHashStrategy implements LoadBalanceStrategy {

    private static final int VIRTUAL_NODE_COUNT = 160;
    private final SortedMap<Integer, SchedulerNode> hashRing = new TreeMap<>();

    @Override
    public String getName() {
        return "CONSISTENT_HASH";
    }

    @Override
    public SchedulerNode select(List<SchedulerNode> availableNodes, TaskDefinition task, TaskInstance instance) {
        if (availableNodes == null || availableNodes.isEmpty()) {
            return null;
        }

        rebuildHashRing(availableNodes);

        String key = task.getTaskKey() + ":" + instance.getInstanceId();
        int hash = getHash(key);

        if (!hashRing.containsKey(hash)) {
            SortedMap<Integer, SchedulerNode> tailMap = hashRing.tailMap(hash);
            if (tailMap.isEmpty()) {
                hash = hashRing.firstKey();
            } else {
                hash = tailMap.firstKey();
            }
        }

        return hashRing.get(hash);
    }

    private synchronized void rebuildHashRing(List<SchedulerNode> nodes) {
        hashRing.clear();
        for (SchedulerNode node : nodes) {
            for (int i = 0; i < VIRTUAL_NODE_COUNT; i++) {
                String virtualNodeKey = node.getNodeId() + "-" + i;
                int hash = getHash(virtualNodeKey);
                hashRing.put(hash, node);
            }
        }
    }

    private int getHash(String key) {
        int h = 0;
        for (int i = 0; i < key.length(); i++) {
            h = 31 * h + key.charAt(i);
        }
        return Math.abs(h);
    }
}
