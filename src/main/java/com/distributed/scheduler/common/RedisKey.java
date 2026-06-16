package com.distributed.scheduler.common;

public class RedisKey {

    public static final String PREFIX = "scheduler:";

    public static final String TASK_DEFINITION = PREFIX + "task:def:";

    public static final String TASK_INSTANCE = PREFIX + "task:instance:";

    public static final String TASK_TIME_WHEEL = PREFIX + "task:wheel";

    public static final String NODE_REGISTRY = PREFIX + "node:registry";

    public static final String NODE_HEARTBEAT = PREFIX + "node:heartbeat:";

    public static final String NODE_LOAD = PREFIX + "node:load:";

    public static final String LEADER_ELECTION = PREFIX + "leader:election";

    public static final String LEADER_INFO = PREFIX + "leader:info";

    public static final String TASK_OWNERSHIP = PREFIX + "task:ownership:";

    public static final String TASK_DISPATCH_QUEUE = PREFIX + "task:dispatch:queue";

    public static final String TASK_EXECUTE_QUEUE = PREFIX + "task:execute:queue:";

    public static final String TASK_RESULT_QUEUE = PREFIX + "task:result:queue";

    public static final String TASK_LOCK = PREFIX + "lock:task:";

    public static final String SCHEDULER_LOCK = PREFIX + "lock:scheduler";

    public static final String RETRY_QUEUE = PREFIX + "task:retry:queue";

    public static final String DEAD_LETTER_QUEUE = PREFIX + "task:dead:queue";

    public static String getTaskDefinitionKey(String taskKey) {
        return TASK_DEFINITION + taskKey;
    }

    public static String getTaskInstanceKey(String instanceId) {
        return TASK_INSTANCE + instanceId;
    }

    public static String getNodeHeartbeatKey(String nodeId) {
        return NODE_HEARTBEAT + nodeId;
    }

    public static String getNodeLoadKey(String nodeId) {
        return NODE_LOAD + nodeId;
    }

    public static String getTaskOwnershipKey(String taskKey) {
        return TASK_OWNERSHIP + taskKey;
    }

    public static String getTaskExecuteQueueKey(String nodeId) {
        return TASK_EXECUTE_QUEUE + nodeId;
    }

    public static String getTaskLockKey(String taskKey) {
        return TASK_LOCK + taskKey;
    }
}
