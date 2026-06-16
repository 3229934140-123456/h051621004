package com.distributed.scheduler.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.distributed.scheduler.entity.TaskDefinition;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.time.LocalDateTime;
import java.util.List;

@Mapper
public interface TaskDefinitionMapper extends BaseMapper<TaskDefinition> {

    @Select("SELECT * FROM task_definition WHERE status = 'PENDING' AND next_fire_time <= #{time}")
    List<TaskDefinition> findTasksToFire(@Param("time") LocalDateTime time);

    @Select("SELECT * FROM task_definition WHERE status IN ('PENDING', 'PAUSED')")
    List<TaskDefinition> findAllActiveTasks();

    @Select("SELECT * FROM task_definition WHERE status = 'PENDING' AND next_fire_time IS NOT NULL")
    List<TaskDefinition> findAllScheduledTasks();

    @Select("SELECT * FROM task_definition WHERE owner_node = #{nodeId} AND status = 'PENDING'")
    List<TaskDefinition> findTasksByOwner(@Param("nodeId") String nodeId);

    @Select("SELECT * FROM task_definition WHERE owner_node IS NULL AND status = 'PENDING'")
    List<TaskDefinition> findUnassignedTasks();

    @Select("SELECT * FROM task_definition WHERE task_key = #{taskKey}")
    TaskDefinition findByTaskKey(@Param("taskKey") String taskKey);
}
