package com.redxun.pushdmp.influx.sync;

import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.parser.Feature;
import com.redxun.core.feign.ConfigFeignClient;
import com.redxun.core.kafka.KafkaXinkeCloudProducer;
import com.redxun.core.kafka.KafkaXinkeProducer;
import com.redxun.core.util.redis.RedisLock;
import com.redxun.pushdmp.dto.ObjectInfoDTO;
import com.redxun.pushdmp.entity.BigDataDevice;
import com.redxun.pushdmp.influx.config.Constant;
import com.redxun.pushdmp.influx.entity.InfluxDBQueryParam;
import com.redxun.pushdmp.influx.service.InfluxDBService;
import com.redxun.pushdmp.service.DevicePointRelationService;
import com.xxl.job.core.handler.IJobHandler;
import com.xxl.job.core.handler.annotation.XxlJob;
import lombok.extern.slf4j.Slf4j;
import org.codehaus.jackson.map.ObjectMapper;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.context.config.annotation.RefreshScope;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.Collectors;


/**
 * @Description influxDB数据推送定时任务 15分钟1次 其他数据
 * @Author abao
 * @Date 2024/11/05
 */
@Slf4j
@Component
@RefreshScope
public class InfluxDBPushJobSyncOther extends IJobHandler {

    @Autowired
    private KafkaXinkeProducer kafkaXinkeProducer;

    @Autowired
    private KafkaXinkeCloudProducer kafkaXinkeCloudProducer;


    @Autowired
    private DevicePointRelationService devicePointRelationService;

    @Autowired
    private ConfigFeignClient configFeignClient;


    @Autowired
    private ThreadPoolExecutor pushDmpThreadPoolExecutorOther;

    @Autowired
    private InfluxDBService influxDBService;

    @Autowired
    private InfluxDBPushService influxDBPushService;


    @Value("${data.projectId}")
    private String projectIds;

    @Value("${spring.kafka.xinke.producer.topics}")
    private String topics;

    @Value("${spring.kafka.xinke.cloud.producer.topics}")
    private String cloudTopics;

    @Autowired
    private RedisTemplate<String, String> redisTemplateString;

    @XxlJob("influxDBSyncOther")
    @Override
    public void execute() throws Exception {
        log.info("influxDB-定时任务执行：其他数据推送DMP");

        String key = "jd_job_influxDBSyncOther_redis";
        if (!RedisLock.lock(key, 60 * 10)) {
            log.warn("influxDB-定时任务执行：其他数据推送DMP-重复调度本次抛弃");
            return;
        }
        syncOther();
    }


    /***
     * @description 其他系统及设备（给水系统、排水系统、 电梯系统、视频监控系统、停车管理系统、防盗报警系统、门禁管理系统、配电监测系统、能源管理系统）
     * @throws Exception
     */
    public void syncOther() {
        Map<String, String> deviceTypeCodeMap = devicePointRelationService.deviceTypeCodeMap();
        //获取项目id
        Map<String, String> projectMap = configFeignClient.getProjectRelationMap();
        projectMap.forEach((projectId, wdProjectid) -> {
            if (!projectIds.contains(projectId)) {
                return;
            }
            // 统计当前广场最终推送成功的 DMP 条数
            LongAdder successCounter = new LongAdder();
            long l = System.currentTimeMillis();
            log.warn("[Other] 广场:{},Other数据上传", projectId);
            try {
                //获取设备
                List<ObjectInfoDTO> deviceListJsxt = influxDBPushService.queryEquipByClassCode(Constant.GROUP_CODE, projectId, "WSDW");
                List<ObjectInfoDTO> deviceList = new ArrayList<>(deviceListJsxt);

                List<ObjectInfoDTO> deviceListPsxt = influxDBPushService.queryEquipByClassCode(Constant.GROUP_CODE, projectId, "WSST");
                deviceList.addAll(deviceListPsxt);

                List<ObjectInfoDTO> deviceListDtxt = influxDBPushService.queryEquipByClassCode(Constant.GROUP_CODE, projectId, "SEEL");
                deviceList.addAll(deviceListDtxt);

                List<ObjectInfoDTO> deviceListSpjk = influxDBPushService.queryEquipByClassCode(Constant.GROUP_CODE, projectId, "SPVS");
                deviceList.addAll(deviceListSpjk);

                List<ObjectInfoDTO> deviceListTcgl = influxDBPushService.queryEquipByClassCode(Constant.GROUP_CODE, projectId, "WEGM");
                deviceList.addAll(deviceListTcgl);

                List<ObjectInfoDTO> deviceListFdbj = influxDBPushService.queryEquipByClassCode(Constant.GROUP_CODE, projectId, "SPIA");
                deviceList.addAll(deviceListFdbj);

                List<ObjectInfoDTO> deviceListMjgl = influxDBPushService.queryEquipByClassCode(Constant.GROUP_CODE, projectId, "SPEG");
                deviceList.addAll(deviceListMjgl);

                List<ObjectInfoDTO> deviceListPdjk = influxDBPushService.queryEquipByClassCode(Constant.GROUP_CODE, projectId, "SETD");
                deviceList.addAll(deviceListPdjk);

                log.warn("[Other] 广场:{},Other获取设备数据总数:{}", projectId, deviceList.size());
                // 等待当前广场下所有设备任务执行完成
                CountDownLatch latch = new CountDownLatch(deviceList.size());
                deviceList.forEach(infoDTO -> pushDmpThreadPoolExecutorOther.execute(() -> {
                    try {
                        pushDeviceDmpData(infoDTO, projectId, wdProjectid, deviceTypeCodeMap, "Other", successCounter);
                    } finally {
                        latch.countDown();
                    }
                }));
                try {
                    // 最多等待时长，防止线程池异常导致永久阻塞
                    boolean completed = latch.await(1000 * 10, TimeUnit.MILLISECONDS);
                    if (completed) {
                        log.warn("[Other] 广场:{},Other 设备上传完成，总数:{},成功:{},耗时:{}ms",
                                projectId, deviceList.size(), successCounter.sum(), (System.currentTimeMillis() - l));
                    } else {
                        log.error("[Other] 广场:{},Other 设备上传超时！应处理:{},实际完成:{},剩余:{},耗时:{}ms",
                                projectId, deviceList.size(), successCounter.sum(), latch.getCount(), (System.currentTimeMillis() - l));
                    }
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    log.error("[Other] 广场:{},Other 等待设备线程完成被中断，已发送:{},剩余:{}个未处理",
                            projectId, successCounter.sum(), latch.getCount(), ie);
                }
                log.warn("[Other] 广场:{},Other 数据上传结束，查询到对象总数:{}", projectId, deviceList.size());
            } catch (Exception e) {
                log.error("[Other] 广场:{},Other数据上传异常", projectId, e);
            }
        });
    }

    /**
     * 推送设备数据
     *
     * @param infoDTO
     * @param projectId
     * @param wdProjectid
     * @param deviceTypeCodeMap
     * @param logTag
     * @param successCounter
     */
    private void pushDeviceDmpData(ObjectInfoDTO infoDTO, String projectId, String wdProjectid, Map<String, String> deviceTypeCodeMap, String logTag, LongAdder successCounter) {
        try {
            //拼接基础数据
            BigDataDevice bigDataDevice = influxDBPushService.perfectBaseData(infoDTO, projectId, wdProjectid, deviceTypeCodeMap, null);
            if (bigDataDevice == null) {
                log.warn("[{}] 广场:{},设备类型不存在:{}", logTag, projectId, infoDTO.getClassCode() + "-" + infoDTO.getId());
                return;
            }
            //查询Redis
            Map<String, String> latestData = null;
            try {
                String redisKey = "jd:iot:" + projectId + ":" + infoDTO.getId();
                Map<Object, Object> redisData = redisTemplateString.opsForHash().entries(redisKey);
                if (!redisData.isEmpty()) {
                    long now = System.currentTimeMillis();
                    long expireMillis = 60 * 60 * 1000L;
                    latestData = redisData.entrySet().stream().map(e -> parseRedisPoint(e, now, expireMillis, projectId, infoDTO.getId(), logTag)).filter(Objects::nonNull).collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
                    if (latestData.isEmpty()) {
                        latestData = null;
                        log.warn("[{}] 广场:{},设备:{},redis数据已全部过期", logTag, projectId, infoDTO.getId());
                    }
                } else {
                    log.warn("[{}] 广场:{},设备:{},redis无数据", logTag, projectId, infoDTO.getId());
                }
            } catch (Exception e) {
                log.error("[{}] 广场:{},设备:{},查询redis异常", logTag, projectId, infoDTO.getId(), e);
            }
            if (latestData == null) {
                return;
            }
            //Redis没数据就查询InfluxDB
            /*if (latestData == null) {
                InfluxDBQueryParam param = new InfluxDBQueryParam();
                param.setProjectId(projectId);
                param.setObjectId(infoDTO.getId());
                List<Map<String, String>> influxData = influxDBService.queryPushDmpData(param);
                if (influxData == null || influxData.isEmpty()) {
                    log.warn("[{}] 广场:{},设备:{},influxDB无数据", logTag, projectId, infoDTO.getId());
                    return;
                }
                latestData = influxData.get(0);
            }*/
            // 拼接DMP数据格式
            JSONObject jsonData = influxDBPushService.getDmpData(projectId, infoDTO, null, latestData);
            if (jsonData == null || jsonData.isEmpty()) {
                log.warn("[{}] 广场:{},设备:{},DMP数据为空", logTag, projectId, infoDTO.getId());
                return;
            }
            bigDataDevice.setData(jsonData);
            String json = new ObjectMapper().writeValueAsString(bigDataDevice);
            JSONObject jsonObject = JSONObject.parseObject(json, Feature.OrderedField);

            //推送dmp到kafka
            kafkaXinkeCloudProducer.send(cloudTopics, jsonObject);
            //log.warn("[{}] 广场:{},推送DMP数据:{}", logTag, projectId, jsonObject);

            // 成功推送计数
            if (successCounter != null) {
                successCounter.increment();
            }
        } catch (Exception e) {
            log.error("[{}] 广场:{},设备:{},推送DMP异常", logTag, projectId, infoDTO.getId(), e);
        }
    }


    /**
     * 解析 Redis 数据
     *
     * @param entry
     * @param now
     * @param expireMillis
     * @param projectId
     * @param deviceId
     * @param logTag
     * @return
     */
    private Map.Entry<String, String> parseRedisPoint(Map.Entry<Object, Object> entry, long now, long expireMillis, String projectId, String deviceId, String logTag) {
        try {
            String pointCode = String.valueOf(entry.getKey());
            String valueWithTs = String.valueOf(entry.getValue());
            if (valueWithTs == null || !valueWithTs.contains("|")) {
                return null;
            }
            String[] arr = valueWithTs.split("\\|");
            if (arr.length != 2) {
                return null;
            }
            long dataTime = LocalDateTime.parse(arr[0], DateTimeFormatter.ofPattern("yyyyMMddHHmmss")).atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
            if (now - dataTime <= expireMillis) {
                return new AbstractMap.SimpleEntry<>(pointCode, arr[1]);
            }
        } catch (Exception e) {
            log.warn("[{}] 广场:{},设备:{},redis点位解析失败", logTag, projectId, deviceId);
        }
        return null;
    }
}
