# 官方协议映射

依据 2026-12-29 可访问的 [Frigate MQTT](https://docs.frigate.video/integrations/mqtt/)、[HTTP Config](https://docs.frigate.video/integrations/api/config-config-get/) 和 [认证说明](https://docs.frigate.video/configuration/authentication/) 独立实现。HTTP API 文档路径相对 API 根，实际访问 `/api/config`。

| 输入依据 | 插件处理 | ThingsPanel |
| --- | --- | --- |
| GET /api/config cameras 字典 | 仅提取配置 ID、friendly_name、enabled | 分页发现；remote_id 绑定；HTTP 状态 |
| GET /api/events/{id} end_time | 轮询已知未结束对象，确认实际结束 | recovered=true 的 object_end；不补造未观察的区域进出 |
| available=online/stopped/offline | 独立记录进程可用性 | frigate_available；不作为新识别 |
| camera/status/detect | online/offline/disabled 原样状态 | detection_status；不是物理摄像头可达证明 |
| events type=new/update/end, after.id | 同一对象生命周期与终态墓碑 | object_start/update/end |
| after.current_zones | 按时间递增观测比较集合 | zone_enter/exit |
| after.label, false_positive | 仅有效人车标签 | 事件 label 参数可供规则筛选 |
| frame_time/start_time/end_time/top_score | 保留上游秒时间和置信度 | 事件参数；不换成发送时间 |

不订阅 snapshot、audio、reviews、tracked_object_update，不调用 restart、config save、set、媒体端点。不复制上游 JSON 示例或实现源代码，不内置上游密钥或地址。

本版本 Bearer token 到期由租户更新，不实现 Frigate 用户管理、登录或 token 自动刷新。无认证 5000 入口仅适用于受控网络；自签证书须由部署方加入系统 CA。
