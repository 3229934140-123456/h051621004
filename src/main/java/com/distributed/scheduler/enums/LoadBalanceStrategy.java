package com.distributed.scheduler.enums;

public enum LoadBalanceStrategy {
    ROUND_ROBIN,
    LEAST_LOAD,
    CONSISTENT_HASH,
    RANDOM,
    WEIGHTED_ROUND_ROBIN
}
