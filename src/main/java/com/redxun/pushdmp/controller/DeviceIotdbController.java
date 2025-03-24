
package com.redxun.pushdmp.controller;

import com.redxun.common.annotation.ClassDefine;
import com.redxun.common.base.entity.JsonResult;
import com.redxun.pushdmp.service.impl.DevicePointRelationServiceImpl;
import io.swagger.annotations.Api;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@Slf4j
@RestController
@RequestMapping("/datacenter/device")
@Api(tags = "设备采集值查询")
@ClassDefine(title = "设备采集值查询", alias = "DeviceController", path = "/datacenter/device", packages = "datacenter", packageName = "子系统名称")
public class DeviceIotdbController {


    @Autowired
    private DevicePointRelationServiceImpl devicePointRelationService;


    @GetMapping(value = "/findDevicePointRelationList")
    public JsonResult findDevicePointRelationList() {
        JsonResult jsonResult = JsonResult.getSuccessResult("返回数据成功!");
        jsonResult.setData(devicePointRelationService.selectList());
        return jsonResult;
    }

    /**
     * 重新读取缓存
     *
     * @return
     */
    @GetMapping(value = "/loadDevicePointRelCache")
    public JsonResult loadDevicePointRelCache() {
        JsonResult jsonResult = JsonResult.getSuccessResult("返回数据成功!");
        jsonResult.setData(devicePointRelationService.loadDevicePointRelCache());
        return jsonResult;
    }

}

