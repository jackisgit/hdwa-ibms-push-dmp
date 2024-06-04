package com.redxun.pushdmp.service.sync;

import com.xxl.job.core.handler.IJobHandler;
import com.xxl.job.core.handler.annotation.XxlJob;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;


@Slf4j
@Component
public class JobTest extends IJobHandler {

    @XxlJob("jobTestaabbccdd")
    @Override
    public void execute() {
        log.info("定时任务执行：任务测试");
    }
}
