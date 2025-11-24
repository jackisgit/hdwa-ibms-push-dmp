package com.redxun.pushdmp.control;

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
@RequestMapping("/pushdmp/device")
@Api(tags = "点位数据映射")
@ClassDefine(title = "点位数据映射", alias = "DeviceController", path = "/pushdmp/device", packages = "pushdmp", packageName = "点位数据映射")
public class DevicePointRelationControl {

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
