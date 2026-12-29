# 验收状态

模拟输入、原生平台、真实 Frigate、物理摄像头分别记录。

| 层次 | 结果与证据 |
| --- | --- |
| Go / HTTP | 本地 race 与 Linux CI 通过；分页、Bearer、401、重定向拒绝、格式错误、状态损坏/写失败、去重、乱序、终态、7天保留与结束补查 |
| 真实 MQTT / 合成事件 | 本机 Mosquitto 2.0.18 与 Linux Mosquitto 2.0.22 通过；start/update/end 各1，zone enter/exit各2；retained历史过滤、解绑停止、重绑状态恢复 |
| 故障注入 | 仅终止测试专属broker再重启：重连计数2且start仍1；临时使测试状态目录不可写：QoS1未ACK，恢复后重投且update1 |
| Linux CI | [52416222717](https://github.com/ThingsPanel/thingspanel-device-connector-frigate/actions/runs/52416222717) 实际归档日志全通过，26.240秒，已检查没有FAIL；脚本强制pipefail，broker就绪失败阻断后续构建 |
| Linux AMD64容器 | 最终固定摘要镜像：UID/GID65534、只读根、非特权、128MiB、0.25CPU、持久/data，health=ok；缺可写状态目录启动失败；镜像含SDK与依赖许可 |
| Linux ARM64容器 | 原始OCI各层与config校验后离线载入（daemon拉取EOF，未改网络）；真实UID65534/只读根/128MiB/0.25CPU+/data健康及重启持久probe通过；无挂载启动exit1。见[ARM64证据](arm64-container-acceptance.json) |
| 正式Agent自动安装 | 阻塞：受检Agent不允许所需持久挂载；未更改安装器/共享签名目录，目录JSON仅维护方评审草稿 |
| 原生平台事件/规则 | Docker恢复后，用正常API创建专属测试租户、模板/五事件、普通MQTT设备及场景/告警并读回；username-only连接认证和PUBACK通过。处理器人工绑定fixture未读回遥测；本设备event/telemetry业务receipt=0、event_datas=0、场景执行=0，仅state_transition processed=1、quarantine=0。平台入口/worker待维护方定位；没有伪造托管身份，不能报告联动通过 |
| 真实Frigate HTTP/MQTT与物理识别 | 未验：恢复后0.18.4镜像拉取约12分钟停滞，已中止自己的pull，未创建上游容器；无物理摄像头 |

最终镜像、架构、app摘要和来源见 [release-1.0.0.json](release-1.0.0.json)。仅元数据接入，不提供媒体服务。首轮CI绿灯曾掩盖Linux broker启动失败，已经修正；最终只使用上表重新通过的运行结果。

正式资源中心已接收 `frigate / 1.0.0 / device`，投稿ID `df9f777d-9fff-4cfa-b2d7-2170bf2bed3b`，读回pending且输入差异0，未审批。

平台限定只读核验摘要见 [platform-acceptance-summary.json](platform-acceptance-summary.json)。专属测试租户资料留在本机受控验收索引，方便维护方复查；没有继续发起查询或改共享服务。
