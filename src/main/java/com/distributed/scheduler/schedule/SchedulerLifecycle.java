package com.distributed.scheduler.schedule;

import com.distributed.scheduler.config.SchedulerConfig;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class SchedulerLifecycle {

    private final TaskScheduler taskScheduler;
    private final SchedulerConfig schedulerConfig;

    @PostConstruct
    public void init() {
        log.info("Initializing scheduler lifecycle for node: {}", schedulerConfig.getNode().getNodeId());
        taskScheduler.start();
    }

    @PreDestroy
    public void destroy() {
        log.info("Shutting down scheduler for node: {}", schedulerConfig.getNode().getNodeId());
        taskScheduler.stop();
    }
}
