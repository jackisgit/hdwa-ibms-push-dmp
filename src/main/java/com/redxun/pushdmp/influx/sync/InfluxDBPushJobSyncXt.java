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
import java.util.concurrent.ThreadPoolExecutor;
import java.util.stream.Collectors;


/**
 * @Description influxDB数据推送定时任务 5分钟1次 系统
 * @Author abao
 * @Date 2024/11/05
 */
@Slf4j
@Component
@RefreshScope
public class InfluxDBPushJobSyncXt extends IJobHandler {

    @Autowired
    private KafkaXinkeProducer kafkaXinkeProducer;

    @Autowired
    private KafkaXinkeCloudProducer kafkaXinkeCloudProducer;


    @Autowired
    private ConfigFeignClient configFeignClient;

    @Autowired
    private ThreadPoolExecutor dmpThreadPoolExecutor;

    @Autowired
    private InfluxDBService influxDBService;

    @Autowired
    private InfluxDBPushService influxDBPushService;

    @Value("${spring.kafka.xinke.producer.topics}")
    private String topics;

    @Value("${spring.kafka.xinke.cloud.producer.topics}")
    private String cloudTopics;

    @Autowired
    RedisTemplate<String, String> redisTemplateString;

    @Value("${data.projectId}")
    private String projectIds;

    @XxlJob("influxDBSyncXt")
    @Override
    public void execute() throws Exception {
        log.warn("influxDB-定时任务执行：系统数据推送DMP");

        String key = "jd_job_influxDBSyncXt_redis";
        if (!RedisLock.lock(key, 60 * 4)) {
            log.warn("influxDB-定时任务执行：系统数据推送DMP-重复调度本次抛弃");
            return;
        }

        syncXt();
    }

    /***
     * 慧云公共照明系统（HYPL）
     * 慧云夜景照明系统（HYNL）
     * 慧云暖通空调系统（HYHVAC）
     * 慧云给排水系统（HYWSD）
     * 慧云电梯运行系统（HYELEV）
     * 慧云视频监控系统（HYVS）
     * 慧云停车管理系统（HYGM）
     * 慧云防盗报警系统（HYSA）
     * 慧云门禁管理系统（HYAC）
     * 慧云变配电监测系统（HYETD）
     * 慧云客流统计系统（HYPFS）
     * 慧云能源管理系统（HYEM）
     * @description 系统及设备
     * @throws Exception
     */
    public void syncXt() {
        Map<String, String> projectMap = configFeignClient.getProjectRelationMap();

        projectMap.forEach((projectId, wdProjectid) -> {
            if (!projectIds.contains(projectId)) {
                return;
            }
            try {
                dmpThreadPoolExecutor.execute(() -> {
                    log.warn("[Xt] 广场:{},Xt数据上传", projectId);
                    //排水系统
                    sendXt(projectId, wdProjectid, "WSST", "慧云排水系统", "HYWSD");
                    //给水系统
                    sendXt(projectId, wdProjectid, "WSDW", "慧云给水系统", "HYWSD");
                    //客流
                    sendXt(projectId, wdProjectid, "WEPM", "慧云客流统计系统", "HYPFS");
                    //公共照明
                    sendXt(projectId, wdProjectid, "SELT", "慧云公共照明系统", "HYPL");
                    //夜景照明
                    sendXt(projectId, wdProjectid, "SEYJ", "慧云夜景照明系统", "HYNL");
                    //暖通空调
                    sendXt(projectId, wdProjectid, "HVAC", "慧云暖通空调系统", "HYHVAC");
                    //环境品质
                    sendXt(projectId, wdProjectid, "WEIE", "环境品质系统", "HYHVAC");
                    //电梯
                    sendXt(projectId, wdProjectid, "SEEL", "慧云电梯运行系统", "HYELEV");
                    //视频监控
                    sendXt(projectId, wdProjectid, "SPVS", "慧云视频监控系统", "HYVS");
                    //停车
                    sendXt(projectId, wdProjectid, "WEGM", "慧云停车管理系统", "HYGM");
                    //防盗报警
                    sendXt(projectId, wdProjectid, "SPIA", "慧云防盗报警系统", "HYSA");
                    //门禁
                    sendXt(projectId, wdProjectid, "SPEG", "慧云门禁管理系统", "HYAC");
                    //变配电
                    sendXt(projectId, wdProjectid, "SETD", "慧云变配电监测系统", "HYETD");
                    //能源
                    sendXt(projectId, wdProjectid, "WEEM", "慧云能源管理系统", "HYEM");
                });
            } catch (Exception e) {
                log.error("广场:{},Xt数据上传异常", projectId, e);
            }
        });
    }


    /**
     * @param projectId
     * @param deviceCode deviceCode
     * @param msg
     * @param deviceType 信科子系统编码
     */
    public void sendXt(String projectId, String wdProjectId, String deviceCode, String msg, String deviceType) {
        try {
            List<ObjectInfoDTO> objectInfoDTOList = influxDBPushService.querySubSystemList(Constant.GROUP_CODE, projectId, deviceCode);
            log.warn("[Xt] 广场:{},Xt获取设备数据总数:{}-{}", projectId, objectInfoDTOList.size(), msg);
            for (ObjectInfoDTO infoDTO : objectInfoDTOList) {
                BigDataDevice bigDataDevice = influxDBPushService.perfectBaseData(infoDTO, projectId, wdProjectId, null, deviceType);
                if (bigDataDevice == null) {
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
                        latestData = redisData.entrySet().stream().map(e -> parseRedisPoint(e, now, expireMillis, projectId, infoDTO.getId())).filter(Objects::nonNull).collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
                        if (latestData.isEmpty()) {
                            latestData = null;
                            log.warn("[Xt] 广场:{},设备:{},redis数据已全部过期", projectId, infoDTO.getId());
                        }
                    } else {
                        log.warn("[Xt] 广场:{},设备:{},redis无数据", projectId, infoDTO.getId());
                    }
                } catch (Exception e) {
                    log.error("[Xt] 广场:{},设备:{},查询redis异常", projectId, infoDTO.getId(), e);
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
                        log.warn("[Xt] 广场:{},设备:{},influxDB无数据", projectId, infoDTO.getId());
                        return;
                    }
                    latestData = influxData.get(0);
                }*/
                // 拼接DMP数据格式
                JSONObject jsonData = influxDBPushService.getDmpData(projectId, infoDTO, deviceCode, latestData);
                if (jsonData == null || jsonData.isEmpty()) {
                    log.warn("[Xt] 广场:{},设备:{},DMP数据为空", projectId, infoDTO.getId());
                    return;
                }
                bigDataDevice.setData(jsonData);
                String json = new ObjectMapper().writeValueAsString(bigDataDevice);
                JSONObject jsonObject = JSONObject.parseObject(json, Feature.OrderedField);
                //推送dmp到kafka
                //kafkaXinkeCloudProducer.send(cloudTopics, jsonObject);
                log.warn("[Xt] 广场:{},推送DMP数据:{}", projectId, jsonObject);
            }
        } catch (Exception e) {
            log.error("[Xt] 广场:{},Xt数据上传异常", projectId, e);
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
     * @return
     */
    private Map.Entry<String, String> parseRedisPoint(Map.Entry<Object, Object> entry, long now, long expireMillis, String projectId, String deviceId) {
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
            log.warn("[Xt] 广场:{},设备:{},redis点位解析失败", projectId, deviceId);
        }
        return null;
    }
}
