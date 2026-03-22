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
import java.util.AbstractMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.Collectors;


/**
 * @Description influxDB数据推送定时任务  5分钟1次  除冷源设备外的暖通空调设备
 * @Author abao
 * @Date 2024/11/05
 */
@Slf4j
@Component
@RefreshScope
public class InfluxDBPushJobSyncKt extends IJobHandler {

    @Autowired
    private KafkaXinkeProducer kafkaXinkeProducer;

    @Autowired
    private KafkaXinkeCloudProducer kafkaXinkeCloudProducer;

    @Autowired
    private DevicePointRelationService devicePointRelationService;

    @Autowired
    private ConfigFeignClient configFeignClient;

    @Autowired
    private ThreadPoolExecutor pushDmpThreadPoolExecutorKt;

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
    RedisTemplate<String, String> redisTemplateString;


    @XxlJob("influxDBSyncKt")
    @Override
    public void execute() {
        log.warn("influxDB-定时任务执行：暖通空调数据推送DMP");

        String key = "jd_job_influxDBSyncKt_redis";
        if (!RedisLock.lock(key, 60 * 4)) {
            log.warn("influxDB-定时任务执行：暖通空调数据推送DMP-重复调度本次抛弃");
            return;
        }

        syncKt();
    }


    /***
     * @description 给水、排水、DDC、环境品质、空调末端
     */
    public void syncKt() {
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
            log.warn("[Kt] 广场:{},Kt数据上传", projectId);
            try {
                List<ObjectInfoDTO> deviceListJs = influxDBPushService.queryEquipByClassCode(Constant.GROUP_CODE, projectId, "WSDW");
                List<ObjectInfoDTO> deviceListPs = influxDBPushService.queryEquipByClassCode(Constant.GROUP_CODE, projectId, "WSST");
                List<ObjectInfoDTO> deviceListDdc = influxDBPushService.queryEquipByClassCode(Constant.GROUP_CODE, projectId, "WEBA");
                List<ObjectInfoDTO> deviceListHjpz = influxDBPushService.queryEquipByClassCode(Constant.GROUP_CODE, projectId, "WEIE");
                List<ObjectInfoDTO> deviceListKtmd = influxDBPushService.queryEquipByClassCode(Constant.GROUP_CODE, projectId, "HVAC");
                List<ObjectInfoDTO> deviceListRy = influxDBPushService.queryEquipByClassCode(Constant.GROUP_CODE, projectId, "ACCH");
                deviceListJs.addAll(deviceListPs);
                deviceListJs.addAll(deviceListDdc);
                deviceListJs.addAll(deviceListHjpz);
                deviceListJs.addAll(deviceListKtmd);
                deviceListJs.addAll(deviceListRy);
                log.warn("[Kt] 广场:{},Kt获取设备数据总数:{}", projectId, deviceListJs.size());
                // 等待当前广场下所有设备任务执行完成
                CountDownLatch latch = new CountDownLatch(deviceListJs.size());
                deviceListJs.forEach(infoDTO -> pushDmpThreadPoolExecutorKt.execute(() -> {
                    try {
                        pushDeviceDmpData(infoDTO, projectId, wdProjectid, deviceTypeCodeMap, "Kt", successCounter);
                    } finally {
                        latch.countDown();
                    }
                }));
                try {
                    // 最多等待时长，防止线程池异常导致永久阻塞
                    boolean completed = latch.await(1000 * 5, TimeUnit.MILLISECONDS);
                    if (completed) {
                        log.warn("[Kt] 广场:{},Kt 设备上传完成，总数:{},成功:{},耗时:{}ms",
                                projectId, deviceListJs.size(), successCounter.sum(), (System.currentTimeMillis() - l));
                    } else {
                        log.error("[Kt] 广场:{},Kt 设备上传超时！应处理:{},实际完成:{},剩余:{},耗时:{}ms",
                                projectId, deviceListJs.size(), successCounter.sum(), latch.getCount(), (System.currentTimeMillis() - l));
                    }
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    log.error("[Kt] 广场:{},Kt 等待设备线程完成被中断，已发送:{},剩余:{}个未处理",
                            projectId, successCounter.sum(), latch.getCount(), ie);
                }
                log.warn("[Kt] 广场:{},Kt 数据上传结束，查询到对象总数:{}", projectId, deviceListJs.size());
            } catch (Exception e) {
                log.error("[Kt] 广场:{},Kt数据上传异常", projectId, e);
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
            long l = System.currentTimeMillis();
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
            log.warn("[{}] 广场:{},设备:{},查询redis耗时:{}", logTag, projectId, infoDTO.getId(), System.currentTimeMillis() - l);
            if (latestData == null) {
                return;
            }
            //Redis没数据就查询InfluxDB
            /*if (latestData == null) {
                InfluxDBQueryParam param = new InfluxDBQueryParam();
                param.setProjectId(projectId);
                param.setObjectId(infoDTO.getId());
                long start = System.currentTimeMillis();
                List<Map<String, String>> influxData = influxDBService.queryPushDmpData(param);
                log.warn("[{}] 广场:{},设备:{},查询influxDB耗时:{}", logTag, projectId, infoDTO.getId(), System.currentTimeMillis() - start);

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
            log.warn("[{}] 广场:{},设备:{},Redis点位解析失败", logTag, projectId, deviceId);
        }
        return null;
    }
}
