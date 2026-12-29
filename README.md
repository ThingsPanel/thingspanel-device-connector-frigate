# ThingsPanel Frigate 摄像头事件接入

把已有 Frigate 的摄像头、处理可用状态、人和车辆识别、区域进出事件接入 ThingsPanel。适合使用 Frigate 的园区、门店和家庭安防规则。只读元数据，不拉取视频、图片、录音、人脸或车牌，不负责转流、转码和媒体存储。

## 使用条件与配置

- 已有启用 MQTT 的 Frigate；插件可访问其 HTTP API 和同一 MQTT broker。
- HTTP 使用受信内网 `/api/config`，或经有效 TLS 证书保护的认证入口（通常 8971），填写 Bearer JWT。JWT 到期需要在接入点更新；本版本不保存账号密码或自动登录。5000 是内部无认证入口，只能放在受控网络。
- MQTT 使用独立的只读订阅账号，允许 `<topic_prefix>/available`、`<topic_prefix>/events` 和 `<topic_prefix>/<camera>/status/detect`。不授予 set/restart 发布权限。支持 `tcp://host:port` 和 `ssl://host:port`；TLS 使用系统 CA，不关闭校验。
- ThingsPanel 平台调用必须注入托管运行身份；每个摄像头使用绑定设备凭据上报，凭据由平台签发。
- **需要持久、可写的 `/data`**（UID/GID 65534）。事件日志不含凭据或媒体。部署时给每个插件实例独占目录，不可被多个进程同时写。

1. 部署插件，配置实例 ID、服务标识 `frigate`、平台后端和设备 MQTT 地址及平台签发的托管运行身份。
2. 在 ThingsPanel 建立 Frigate 接入点，填 `base_url`、`api_token`（按入口需要）、`mqtt_broker`、`mqtt_username`、`mqtt_password` 和 `topic_prefix`（默认 `frigate`）。用户名密码放接入点，不放镜像或 Git。
3. 发现并绑定摄像头。摄像头关联使用配置 ID，不使用可重复的显示名。发现不返回 Frigate 完整配置或媒体地址。
4. 在设备物模型配置下表事件标识；创建对应的场景联动。人车类型用事件参数 `label` 筛选，区域用 `zone` 筛选。
5. 查看设备遥测和规则动作。`object_start` 表示首次有效识别；快照变化会生成 `object_update`，通常不要用它作为一次性入侵告警的触发条件。

## 事件与状态

| 原生事件 method | 含义 |
| --- | --- |
| `object_start` | 首条有效 `new`。每个对象只发一次；person/car/truck/bus/motorcycle/bicycle |
| `object_update` | 已知对象的新观测；首次收到 update 时 `recovered=true`，不补造 start |
| `object_end` | 对象结束，一次性终态；之后迟到的 new/update 不复活 |
| `zone_enter` | `current_zones` 相比上次观测新增区域 |
| `zone_exit` | 离开区域，或已知对象结束时清空当前区域 |

公共参数：`event_id`、`camera`、`label`、`frame_time`、`start_time`、`confidence`、`recovered`；有依据时附 `zone`、`end_time`。置信度为上游 top_score，非本插件识别结果。区域反复进入可分别触发，非“对象曾经进入过”的累计计数。

事件通过设备凭据发布到 `devices/event/<稳定摘要>`，QoS 1，retain=false，内容 `{source_event_id,method,params}`。相同 source ID 重试内容不变。平台应支持 source_event_id 去重；不支持的旧版在崩溃重试窗口可能重复执行规则。MQTT PUBACK 只证明 broker 收到，不等于规则执行或持久化完成。

遥测分开显示 `frigate_available`、`mqtt_connected`、`http_available`、`detection_status`、`stream_health_known`、`event_pipeline_error`、`mqtt_connections`、`observed_at`。平台在线需 MQTT 可达、Frigate available=online、detect role=online、HTTP 配置中摄像头存在同时满足。role 是 Frigate 处理进程状态，不代表物理摄像头可达；旧版未提供 role 时保持未知/离线，不能据此断言摄像头故障。规则应加稳定时长，避免 ffmpeg 看门狗恢复时抖动告警。

## 去重、异常与恢复边界

- 原子保存对象状态和有界 outbox；成功发布后删除待发项。重启恢复待发数据、时间顺序和结束标记。对象记录保留 7 天（长期缺少结束的对象也会有界过期）；每个绑定日志最多 8 MiB、10,000 个对象、1,024 个待发事件、256 KiB 单个输入。
- 相同或更旧时间的非终态更新不回滚区域。终态可关闭同时间对象；更旧终态仅在 end_time 覆盖最新观测时接受。假阳性、未知标签、其他摄像头和历史 retained 事件不触发规则。
- 断线重连重新订阅并重建可用状态，不把 retained online 当作新对象。不承诺断线期间非 retained/QoS0 事件的无损补齐；重连与每 30 秒最多轮询 16 个已知未结束对象的 `/api/events/{id}`，以补查真实 end_time；补查结束标为 `recovered=true`。未知的新对象、丢失的中间区域进出不回补。
- 解绑和配置变更停止旧 worker；托管身份被拒绝时停止所有绑定。取消会排空旧回调，防止旧 worker 覆盖新日志。绑定由启动、平台通知与周期对账恢复，默认 60 秒，`SERVICE_SYNC_INTERVAL` 最小 5 秒。
- 日志满、写入失败、格式错误会记录降级；持久化失败不确认 QoS1 输入并断开，使用稳定客户端 ID 的持久 MQTT session 请求重投（需 broker 保留会话且上游 QoS1）。`event_pipeline_error` 为当前进程内粘性诊断标记，修复原因并重启后清除。容量耗尽时可能丢失上游实时事件，不能当无限事件仓库使用。
- 日志损坏不静默清空，worker 停止并记录错误，调度器每至少 10 秒退避重试。备份 `/data`，恢复有效日志后等待重试或重启。解绑保留日志以抑制短期重绑重复事件；删除相应日志会丢失该去重历史。

## 运行与验证

```sh
GOMAXPROCS=2 go test -race ./...
FRIGATE_TEST_MQTT=tcp://127.0.0.1:59283 GOMAXPROCS=2 go test -race -run TestMQTTFrigateLifecycle -count=1 -v
```

生产运行示例使用受控环境文件（不要提交）：

```sh
docker run -d --name thingspanel-frigate --read-only --user 65534:65534 \
  --cap-drop ALL --security-opt no-new-privileges --memory 128m --cpus 0.25 \
  --mount type=volume,source=thingspanel-frigate-state,target=/data \
  --env-file /secure/frigate-runtime.env \
  ghcr.io/thingspanel/thingspanel-device-connector-frigate@sha256:147f573bf11eae86074090ba94667105ae89c9c9f59c39580c5d7031cbc01ef5
```

运行参数包括 `CONNECTOR_SERVICE_IDENTIFIER=frigate`、唯一 `CONNECTOR_INSTANCE_ID`、`THINGSPANEL_BACKEND_URL`、`TP_MQTT_BROKER`、`TP_PLUGIN_RUNTIME_TOKEN_FILE` 或受控环境中的 token。凭据文件须以只读方式安全注入。`/health` 在 9001；可由受控 Docker 网络访问，不要求暴露到公网。

当前受检 Agent 的容器准备策略禁止可写挂载，**本版本不能直接放进该自动安装目录后宣称可用**。需要目录维护方支持受限持久状态后联调，不修改或绕过安装器安全策略。`plugin-catalog-entry.example.json` 是维护方评审草稿，不是签名安装证明。

[官方映射](docs/official-mapping.md) · [许可与查重](docs/license-evidence.md) · [验收状态](docs/acceptance.md)
