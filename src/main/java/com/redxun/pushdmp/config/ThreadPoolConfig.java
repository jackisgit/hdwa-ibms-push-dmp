package com.redxun.pushdmp.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableAsync;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * 线程池配置类
 *
 * @author chenxin
 * @since 2023-06-16
 */
@Configuration
@EnableAsync
public class ThreadPoolConfig {


    @Bean(name = "dmpThreadPoolExecutor")
    public ThreadPoolExecutor threadPoolExecutor() {
        return new ThreadPoolExecutor(2, 4, 300L,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(1000), new ThreadPoolExecutor.CallerRunsPolicy());
    }


    @Bean(name = "pushDmpThreadPoolExecutorKt")
    public ThreadPoolExecutor pushDmpThreadPoolExecutorKt() {
        return new ThreadPoolExecutor(2, 4, 30L,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(40000), new ThreadPoolExecutor.CallerRunsPolicy());
    }


    @Bean(name = "pushDmpThreadPoolExecutorLy")
    public ThreadPoolExecutor pushDmpThreadPoolExecutorLy() {
        return new ThreadPoolExecutor(2, 4, 30L,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(40000), new ThreadPoolExecutor.CallerRunsPolicy());
    }


    @Bean(name = "pushDmpThreadPoolExecutorZm")
    public ThreadPoolExecutor pushDmpThreadPoolExecutorZm() {
        return new ThreadPoolExecutor(4, 4, 120L,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(40000), new ThreadPoolExecutor.CallerRunsPolicy());
    }

    @Bean(name = "pushDmpThreadPoolExecutorOther")
    public ThreadPoolExecutor pushDmpThreadPoolExecutorOther() {
        return new ThreadPoolExecutor(4, 4, 120L,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(40000), new ThreadPoolExecutor.CallerRunsPolicy());
    }

}