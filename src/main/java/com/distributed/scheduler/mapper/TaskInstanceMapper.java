package com.distributed.scheduler.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.distributed.scheduler.entity.TaskInstance;
import com.distributed.scheduler.enums.TaskStatus;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;
import java.util.List;

@Mapper
public interface TaskInstanceMapper extends BaseMapper<TaskInstance> {

    @Select("SELECT * FROM task_instance WHERE instance_id = #{instanceId}")
    TaskInstance findByInstanceId(@Param("instanceId") String instanceId);

    @Select("SELECT * FROM task_instance WHERE task_id = #{taskId} ORDER BY create_time DESC LIMIT #{limit}")
    List<TaskInstance> findRecentInstances(@Param("taskId") Long taskId, @Param("limit") int limit);

    @Select("SELECT * FROM task_instance WHERE status = 'RUNNING' AND actual_fire_time < #{timeout}")
    List<TaskInstance> findTimeoutInstances(@Param("timeout") LocalDateTime timeout);

    @Update("UPDATE task_instance SET status = #{status}, progress = #{progress}, update_time = NOW() WHERE instance_id = #{instanceId}")
    int updateProgress(@Param("instanceId") String instanceId,
                       @Param("status") TaskStatus status,
                       @Param("progress") Integer progress);

    @Update("UPDATE task_instance SET status = #{status}, result = #{result}, error_message = #{errorMessage}, " +
            "finish_time = #{finishTime}, execution_cost = #{executionCost}, update_time = NOW() " +
            "WHERE instance_id = #{instanceId}")
    int updateResult(@Param("instanceId") String instanceId,
                     @Param("status") TaskStatus status,
                     @Param("result") String result,
                     @Param("errorMessage") String errorMessage,
                     @Param("finishTime") LocalDateTime finishTime,
                     @Param("executionCost") Long executionCost);

    @Select("SELECT * FROM task_instance WHERE status IN ('FAILED', 'TIMEOUT') AND retry_count < max_retry_count")
    List<TaskInstance> findRetryableInstances();
}
