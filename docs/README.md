# 开发文档

这里存放 Ursa 的长期规格、架构决策、调研和运行说明。项目规则从根目录 [AGENTS.md](../AGENTS.md) 开始，术语以 [GLOSSARY.md](../GLOSSARY.md) 为准。

## 当前入口

| 主题 | 入口 |
| --- | --- |
| 项目结构、构建与测试 | [根目录 agent 指南](../AGENTS.md) |
| 服务端配置与验证 | [服务端 agent 指南](../server/AGENTS.md) |
| 配置变量与默认值 | [.env.example](../.env.example)、[配置解析](../server/src/config.rs) |
| 固件工具链、构建与板级验证 | [固件 agent 指南](../firmware/AGENTS.md) |
| 设备动画与界面（已实现并刷入，交互/性能验收待执行） | [能力地图](../CAPABILITY-MAP-device-ui.md)、[小熊形象与动画规格](../SPEC-bear-animation.md)、[设置页与导航规格](../SPEC-device-settings.md)、[实际检查状态](../tasks/todo.md) |
| 在线模型样本 | [Job 控制](../server/tests/job_control_live.md)、[会话执行](../server/tests/session_execution_live.md) |
| 本地声纹离线评估 | [工具使用说明](../tools/speaker_eval/README.md) |

## 新文档的存放约定

按实际需要创建目录与文档：

- `specs/<feature>.md`：功能目标、范围、接口和验收标准。
- `adr/NNNN-<decision>.md`：长期架构决策，记录背景、选择、取舍和影响；变更已生效的决策时用新记录关联前一项。
- `research/<topic>.md`：调研证据、来源、日期和未验证的问题。
- `<topic>.md`：需要长期维护的运行或排障说明。

当前实施计划与任务清单使用仓库根目录的 `tasks/plan.md`、`tasks/todo.md`。实施完成后，将需要长期保留的约定写进对应文档。

文档应链接到当前有效的代码和配置，区分设计目标、已实现行为与实际验证结果。行为、命令或路径变化时同步更新引用。
