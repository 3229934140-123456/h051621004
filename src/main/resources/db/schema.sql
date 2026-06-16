CREATE DATABASE IF NOT EXISTS scheduler_db DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

USE scheduler_db;

CREATE TABLE IF NOT EXISTS task_definition (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    task_name VARCHAR(200) NOT NULL COMMENT '任务名称',
    task_key VARCHAR(100) NOT NULL UNIQUE COMMENT '任务唯一标识',
    task_type VARCHAR(20) NOT NULL COMMENT '任务类型: HTTP, RPC, SHELL, JAVA_BEAN',
    cron_expression VARCHAR(100) NOT NULL COMMENT 'Cron表达式',
    task_params TEXT COMMENT '任务参数(JSON格式)',
    target_address VARCHAR(500) COMMENT '目标地址(URL/命令/服务名)',
    execute_handler VARCHAR(200) COMMENT '执行处理器(JavaBean类名)',
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING' COMMENT '状态: PENDING, PAUSED',
    priority INT NOT NULL DEFAULT 5 COMMENT '优先级 1-10',
    timeout BIGINT DEFAULT 300000 COMMENT '超时时间(毫秒)',
    max_retry_count INT DEFAULT 3 COMMENT '最大重试次数',
    retry_strategy VARCHAR(30) DEFAULT 'EXPONENTIAL_BACKOFF' COMMENT '重试策略',
    load_balance_strategy VARCHAR(30) DEFAULT 'LEAST_LOAD' COMMENT '负载均衡策略',
    router_tag VARCHAR(50) COMMENT '路由标签',
    owner_node VARCHAR(100) COMMENT '负责任务的调度节点ID',
    description VARCHAR(500) COMMENT '任务描述',
    last_fire_time DATETIME COMMENT '上次触发时间',
    next_fire_time DATETIME COMMENT '下次触发时间',
    create_time DATETIME DEFAULT CURRENT_TIMESTAMP,
    update_time DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    create_by VARCHAR(50),
    update_by VARCHAR(50),
    INDEX idx_task_key (task_key),
    INDEX idx_status (status),
    INDEX idx_next_fire_time (next_fire_time),
    INDEX idx_owner_node (owner_node)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='任务定义表';

CREATE TABLE IF NOT EXISTS task_instance (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    instance_id VARCHAR(64) NOT NULL UNIQUE COMMENT '任务实例ID',
    task_id BIGINT NOT NULL COMMENT '任务定义ID',
    task_key VARCHAR(100) NOT NULL COMMENT '任务Key',
    task_params TEXT COMMENT '任务参数',
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING' COMMENT '状态',
    retry_count INT NOT NULL DEFAULT 0 COMMENT '已重试次数',
    max_retry_count INT DEFAULT 3 COMMENT '最大重试次数',
    executor_node VARCHAR(100) COMMENT '执行节点ID',
    scheduled_fire_time DATETIME COMMENT '计划触发时间',
    actual_fire_time DATETIME COMMENT '实际触发时间',
    finish_time DATETIME COMMENT '完成时间',
    execution_cost BIGINT COMMENT '执行耗时(毫秒)',
    result TEXT COMMENT '执行结果',
    error_message TEXT COMMENT '错误信息',
    progress INT DEFAULT 0 COMMENT '执行进度 0-100',
    create_time DATETIME DEFAULT CURRENT_TIMESTAMP,
    update_time DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_instance_id (instance_id),
    INDEX idx_task_id (task_id),
    INDEX idx_task_key (task_key),
    INDEX idx_status (status),
    INDEX idx_executor_node (executor_node),
    INDEX idx_create_time (create_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='任务实例表';

CREATE TABLE IF NOT EXISTS task_execution_log (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    instance_id VARCHAR(64) NOT NULL COMMENT '任务实例ID',
    task_key VARCHAR(100) NOT NULL COMMENT '任务Key',
    log_level VARCHAR(10) DEFAULT 'INFO' COMMENT '日志级别',
    message TEXT NOT NULL COMMENT '日志内容',
    create_time DATETIME DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_instance_id (instance_id),
    INDEX idx_task_key (task_key),
    INDEX idx_create_time (create_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='任务执行日志表';
