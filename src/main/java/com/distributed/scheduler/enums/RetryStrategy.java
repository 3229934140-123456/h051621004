package com.distributed.scheduler.enums;

public enum RetryStrategy {
    FIXED_INTERVAL,
    EXPONENTIAL_BACKOFF,
    LINEAR_BACKOFF,
    NO_RETRY
}
