package com.distributed.scheduler.dispatch;

import com.distributed.scheduler.enums.LoadBalanceStrategy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;

@Slf4j
@Component
@RequiredArgsConstructor
public class LoadBalanceStrategyFactory {

    private final Map<LoadBalanceStrategy, com.distributed.scheduler.dispatch.LoadBalanceStrategy> strategyMap =
            new EnumMap<>(LoadBalanceStrategy.class);

    public LoadBalanceStrategyFactory(List<com.distributed.scheduler.dispatch.LoadBalanceStrategy> strategies) {
        for (com.distributed.scheduler.dispatch.LoadBalanceStrategy strategy : strategies) {
            try {
                LoadBalanceStrategy type = LoadBalanceStrategy.valueOf(strategy.getName());
                strategyMap.put(type, strategy);
                log.info("Registered load balance strategy: {}", strategy.getName());
            } catch (IllegalArgumentException e) {
                log.warn("Unknown load balance strategy: {}", strategy.getName());
            }
        }
    }

    public com.distributed.scheduler.dispatch.LoadBalanceStrategy getStrategy(LoadBalanceStrategy type) {
        com.distributed.scheduler.dispatch.LoadBalanceStrategy strategy = strategyMap.get(type);
        if (strategy == null) {
            log.warn("Strategy {} not found, using default LEAST_LOAD", type);
            strategy = strategyMap.get(LoadBalanceStrategy.LEAST_LOAD);
        }
        return strategy;
    }
}
