# 验收状态

模拟输入、原生平台、真实 Frigate、物理摄像头分别记录。

| 层次 | 结果与证据 |
| --- | --- |
| Go / HTTP | 本地 race 与 Linux CI 通过；分页、Bearer、401、重定向拒绝、格式错误、状态损坏/写失败、去重、乱序、终态、7天保留与结束补查 |
| 真实 MQTT / 合成事件 | 本机 Mosquitto 2.0.18 与 Linux Mosquitto 2.0.22 通过；start/update/end 各1，zone enter/exit各2；retained历史过滤、解绑停止、重绑状态恢复 |
| 故障注入 | 仅终止测试专属broker再重启：重连计数2且start仍1；临时使测试状态目录不可写：QoS1未ACK，恢复后重投且update1 |
| Linux CI | [52416222717](https://github.com/ThingsPanel/thingspanel-device-connector-frigate/actions/runs/52416222717) 实际归档日志全通过，26.240秒，已检查没有FAIL；脚本强制pipefail，broker就绪失败阻断后续构建 |
| Linux AMD64容器 | 最终固定摘要镜像：UID/GID65534、只读根、非特权、128MiB、0.25CPU、持久/data，health=ok；缺可写状态目录启动失败；镜像含SDK与依赖许可 |
| Linux ARM64 | 已构建；匿名拉取索引、架构、镜像config、实际app层二进制独立核对，与本地同源码构建SHA256一致；未执行ARM64 Linux容器 |
| 正式Agent自动安装 | 阻塞：受检Agent不允许所需持久挂载；未更改安装器/共享签名目录，目录JSON仅维护方评审草稿 |
| 原生平台发现/绑定/事件历史/规则动作 | 未验：两个已有授权本地平台入口无法连接，未创建租户、设备或规则；不以fixture代替平台联动 |
| 真实Frigate HTTP/MQTT与物理识别 | 未验：本地Docker不可达，上游0.18.4镜像拉取中断；无物理摄像头 |

最终镜像、架构、app摘要和来源见 [release-1.0.0.json](release-1.0.0.json)。仅元数据接入，不提供媒体服务。首轮CI绿灯曾掩盖Linux broker启动失败，已经修正；最终只使用上表重新通过的运行结果。
