package com.redxun.pushdmp.config;

import org.apache.iotdb.session.pool.SessionPool;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * @author Liurs
 * @title: IotdbConfig
 * @description: TODO
 * @date 2022/10/19 16:46
 */
@Configuration
@ConfigurationProperties(prefix = "iotdb")
public class IotdbConfig {

    @Value("${iotdb.userName:root}")
    private String username;

    @Value("${iotdb.password:root}")
    private String password;

    @Value("${iotdb.host:127.0.0.1}")
    private String ip;

    @Value("${iotdb.maxSize:1000}")
    private int maxSize;

    private static SessionPool sessionPool;

    @Bean
    public SessionPool getSessionPool() {
        if (sessionPool == null) {
            List<String> nodeUrls = Arrays.asList(ip.split(","));
            sessionPool = new SessionPool(nodeUrls, username, password, maxSize);
        }
        return sessionPool;
    }
}
