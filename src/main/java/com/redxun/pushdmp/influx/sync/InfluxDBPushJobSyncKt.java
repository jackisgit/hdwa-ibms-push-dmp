package com.redxun.pushdmp.influx.sync;

import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.parser.Feature;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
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
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.context.config.annotation.RefreshScope;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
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

        String key = "jd_job_influxDBSyncKt";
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
        // 查询是否打印日志
        boolean isPrint = false;
        try {
            String value = redisTemplateString.opsForValue().get("pushDmpData-Kt");
            if (StringUtils.isNotBlank(value)) {
                isPrint = "true".equals(value);
            }
        } catch (Exception e) {
            log.error("查询日志打印状态失败", e);
        }
        boolean finalIsPrint = isPrint;
        Map<String, String> deviceTypeCodeMap = devicePointRelationService.deviceTypeCodeMap();
        //获取项目id
        Map<String, String> projectMap = configFeignClient.getProjectRelationMap();
        projectMap.forEach((projectId, wdProjectid) -> {
            //dmpThreadPoolExecutor.execute(() -> {
            if (!projectIds.contains(projectId)) {
                return;
            }
            // 统计当前广场最终推送成功的 DMP 条数
            LongAdder successCounter = new LongAdder();

            long l = System.currentTimeMillis();
            log.warn("------------------广场:{},Kt数据上传--------------------", projectId);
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
                if (finalIsPrint) {
                    log.warn("广场:{},获取Kt设备数据:{}", projectId, JSONObject.toJSONString(deviceListJs.stream().map(ObjectInfoDTO::getId).collect(Collectors.toList())));
                } else {
                    log.warn("广场:{},获取Kt设备数据:{}", projectId, deviceListJs.size());
                }
                // 等待当前广场下所有设备任务执行完成
                CountDownLatch latch = new CountDownLatch(deviceListJs.size());
                deviceListJs.forEach(infoDTO -> pushDmpThreadPoolExecutorKt.execute(() -> {
                    try {
                        double l1 = System.currentTimeMillis();
                        log.warn("调试广场:{}，设备id:{}，进入线程:{}", projectId, infoDTO.getId(), System.currentTimeMillis());
                        // 推送数据的逻辑
                        double l2 = System.currentTimeMillis();
                        BigDataDevice bigDataDevice = influxDBPushService.perfectBaseData(infoDTO, projectId, wdProjectid, deviceTypeCodeMap, null);
                        log.warn("调试广场:{}，设备id:{}，完善基础数据耗时:{}", projectId, infoDTO.getId(), (System.currentTimeMillis() - l2));
                        if (bigDataDevice == null) {
                            log.warn("广场:{},设备类型不存在-Kt对象:{}", projectId, infoDTO.getClassCode() + "-" + infoDTO.getId());
                            return;
                        }
                        //查询influxDB数据
                        double l22 = System.currentTimeMillis();
                        InfluxDBQueryParam param = new InfluxDBQueryParam();
                        param.setProjectId(projectId);
                        param.setObjectId(infoDTO.getId());
                        List<Map<String, String>> influxData = influxDBService.queryPushDmpData(param);
                        log.warn("调试广场:{}，设备id:{}，查询influxDB数据耗时:{}", projectId, infoDTO.getId(), (System.currentTimeMillis() - l22));

                        if (influxData != null && influxData.size() > 0) {
                            double l3 = System.currentTimeMillis();
                            JSONObject jsonData = influxDBPushService.getDmpData(projectId, infoDTO, null, influxData.get(0));
                            if (jsonData != null && jsonData.size() > 0) {
                                bigDataDevice.setData(jsonData);
                                String json;
                                try {
                                    json = new ObjectMapper().writeValueAsString(bigDataDevice);
                                } catch (JsonProcessingException e) {
                                    throw new RuntimeException(e);
                                }
                                JSONObject jsonObject = JSONObject.parseObject(json, Feature.OrderedField);
                                //kafkaXinkeProducer.send(topics, jsonObject);
                                log.warn("调试广场:{}，设备id:{}，拼接dmp数据耗时:{}", projectId, infoDTO.getId(), (System.currentTimeMillis() - l3));
                                double l4 = System.currentTimeMillis();
                                kafkaXinkeCloudProducer.send(cloudTopics, jsonObject);

                                successCounter.increment();
                                log.warn("调试广场:{}，设备id:{}，推送dmp数据耗时:{}", projectId, infoDTO.getId(), (System.currentTimeMillis() - l4));
                                if (finalIsPrint) {
                                    log.warn("推送DMP syncKt数据:{}", jsonObject);
                                }
                            }
                        } else {
                            log.warn("广场:{},influxDB数据为空-Kt对象:{}", projectId, infoDTO.getId());
                        }
                        log.warn("调试广场:{}，设备id:{}，总耗时:{}", projectId, infoDTO.getId(), (System.currentTimeMillis() - l1));
                    } finally {
                        latch.countDown();
                    }
                }));

                try {
                    // 最多等待时长，防止线程池异常导致永久阻塞
                    latch.await(1000 * 10, TimeUnit.MILLISECONDS);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    log.error("广场:{},Kt等待设备线程完成被中断", projectId, ie);
                }

                //统计日志
                double durationSeconds = (System.currentTimeMillis() - l);
                log.warn("+++++++++++++++++++广场:{},Kt数据上传耗时:{}毫秒,查询到对象总数:{},成功推送总数:{}+++++++++++++++++++", projectId, durationSeconds, deviceListJs.size(), successCounter.sum());
            } catch (Exception e) {
                log.error("广场:{},Kt数据上传异常", projectId, e);
            }
        });
        //});
    }
}
