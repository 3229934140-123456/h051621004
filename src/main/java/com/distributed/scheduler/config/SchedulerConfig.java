package com.distributed.scheduler.config;

import com.distributed.scheduler.enums.LoadBalanceStrategy;
import com.distributed.scheduler.enums.NodeRole;
import com.distributed.scheduler.enums.RetryStrategy;
import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

@Data
@Configuration
@ConfigurationProperties(prefix = "scheduler")
public class SchedulerConfig {

    private NodeConfig node = new NodeConfig();
    private ScheduleConfig schedule = new ScheduleConfig();
    private RetryConfig retry = new RetryConfig();
    private TaskConfig task = new TaskConfig();
    private ElectionConfig election = new ElectionConfig();

    @Data
    public static class NodeConfig {
        private String nodeId;
        private NodeRole role = NodeRole.ALL;
        private String host = "127.0.0.1";
        private int port = 8080;
        private int weight = 1;
        private String[] tags = new String[]{"default"};
    }

    @Data
    public static class ScheduleConfig {
        private long tickDuration = 100;
        private int wheelSize = 600;
        private long preTriggerThreshold = 1000;
    }

    @Data
    public static class RetryConfig {
        private int maxRetryCount = 3;
        private RetryStrategy retryStrategy = RetryStrategy.EXPONENTIAL_BACKOFF;
        private long initialRetryInterval = 10000;
        private long maxRetryInterval = 3600000;
    }

    @Data
    public static class TaskConfig {
        private long defaultTimeout = 300000;
        private LoadBalanceStrategy loadBalanceStrategy = LoadBalanceStrategy.LEAST_LOAD;
    }

    @Data
    public static class ElectionConfig {
        private long leaderLeaseTime = 30000;
        private long heartbeatInterval = 10000;
        private long failoverTimeout = 60000;
    }
}
