package com.distributed.scheduler.entity;

import com.distributed.scheduler.enums.NodeRole;
import com.distributed.scheduler.enums.NodeStatus;
import lombok.Data;

import java.time.LocalDateTime;

@Data
public class SchedulerNode {

    private String nodeId;

    private String host;

    private Integer port;

    private NodeRole role;

    private NodeStatus status;

    private Integer weight = 1;

    private String[] tags;

    private Integer currentLoad = 0;

    private Integer maxLoad = 100;

    private LocalDateTime registerTime;

    private LocalDateTime lastHeartbeatTime;

    private boolean isLeader = false;

    public double getLoadRatio() {
        if (maxLoad <= 0) return 1.0;
        return (double) currentLoad / maxLoad;
    }
}
