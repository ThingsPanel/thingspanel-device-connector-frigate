# 许可与查重证据

2026-12-29 本机独立目标目录不存在；Kit docs/templates 无 Frigate 接入；ThingsPanel 组织前 300 个可见仓库名称无 frigate，正式资源中心 `/api/market/plugins` 返回的 66 个公开条目无 frigate。公开目录不能替代投稿前身份预检。

同类接入已经开源：[官方 Frigate Home Assistant integration](https://github.com/blakeblackshear/frigate-hass-integration) 的 LICENSE Git blob `6b517439b65ba0eb1f3f4290c5b2f065e58ff76a`，GitHub API SPDX=MIT。[Frigate](https://github.com/blakeblackshear/frigate) LICENSE blob `924cb4148cda90ee9d7f7953dcbd9fea31a05874`，SPDX=MIT。作为功能与开放许可证据，未复制这些项目代码或媒体，不分发 Frigate 镜像。

按用户要求，独立实现插件采用 MIT。第三方依赖分别保留原许可；MIT 不覆盖 SDK 或 Paho 等依赖。Kit 本地无 LICENSE，因此仅用于开发契约与流程参考；应用源码和启动对账已独立实现，不沿用其未授权实现代码。

SDK v1.1.0 原始模块没有 LICENSE。[SDK PR #1](https://github.com/ThingsPanel/device-connector-sdk-go/pull/1) 已合并，固定提交 `01080bb994fe7c1f882da1a1d90f127b42854413` 中的 LICENSE_SCOPE 明确授权旧 v1.1.0 提交 `fa39f24ea7bdcbe781029ec515713e7804250134` 使用 Apache-2.0。将两份许可随镜像分发，未变更 SDK pin、旧标签或 go.sum。

依赖清单和通知见 [THIRD_PARTY_NOTICES](../THIRD_PARTY_NOTICES.md) 与 `licenses/`。品牌名称只用于说明互操作对象，不使用 Frigate 标志或宣称官方认证。

## 固定上游源码快照

- [blakeblackshear/frigate](https://github.com/blakeblackshear/frigate/tree/e0780014718b952771387a121e2efa1d3b6638d4)：固定源码提交 `e0780014718b952771387a121e2efa1d3b6638d4`；许可文件证据见上述固定blob。
- [blakeblackshear/frigate-hass-integration](https://github.com/blakeblackshear/frigate-hass-integration/tree/b6b4982abe1d809bbe40b038cef512429b7e1d23)：固定源码提交 `b6b4982abe1d809bbe40b038cef512429b7e1d23`；许可文件证据见上述固定blob。
