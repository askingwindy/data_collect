# DataCollect · 本轮文档收口清单

2026-12-18 晚 · [收口方案](收口方案.md)汇总最终定稿架构（MySQL + OSS 两件套、11 张无外键/无 `sample_group` 表、`dev` 本机 / `prod` 阿里云 RDS 物理隔离、`data_text` + `data_text_signature` 同一事务写入、46 桶紧凑二进制拉链归并取代 ES、24×7 采集无停写窗）。本目录做交接，不替代 [重复性比较 SSD](../sysdesign/重复性比较.md)、[newPlan](../antigravity/newPlan/README.md)、[统一方案 HTML](../原生代码长文采集与交付方案.html)或 [AGENTS.md](../../AGENTS.md)。

| 优先级 | 已同步收口的文档 | 核心收口结论 |
| --- | --- | --- |
| P0 | [重复性比较 SSD](../sysdesign/重复性比较.md)、[交付集去重调研](../sysdesign/交付集去重调研.md) | 放弃 ES 与凌晨 5 小时停写窗及删特征状态机；定稿 `data_text` + `data_text_signature` + 46 桶拉链归并 + 6 MB 有效位图过滤。 |
| P0 | [表状态与任务调度](../sysdesign/表状态与任务调度.md)、[三层数据流](../antigravity/newPlan/候选准正式正式三层数据流.md)、[系统架构与数据流](../系统架构与数据流.md) | 明确现行 8 表 vs 目标 11 表（全无 `FOREIGN KEY`、无 `sample_group`），正文与来源解耦，`data_selection(PK text_id, UK item_id)` 无 `status` 列。 |
| P0 | [运行模式与跨机复核](../sysdesign/运行模式与跨机复核.md)、[数据供给与单机调度](../sysdesign/数据供给与单机调度.md) | 本机 MySQL/目录 = `dev`，阿里云 RDS/OSS = `prod`；统一 6 类相对对象键；24×7 采集与初筛前置；暂缓热调进程数等重型编排。 |
| P1 | [newPlan 总纲与五大专题](../antigravity/newPlan/README.md)、[量产方式](../量产方式.md)、[系统分析与设计](../系统分析与设计.md) | 消除 `sysdesign` 与 `newPlan` 双轨口径冲突；按语言标定字节分层；单件质审与配对复核共用异步模型执行框架。 |
| P1 | [统一方案 HTML](../原生代码长文采集与交付方案.html)、[项目进度](../项目进度.md)、[README](../../README.md)、[AGENTS.md](../../AGENTS.md) | 同步首页四章、目标 11 表字典与状态图、签名容量与归并试算、最新进度与研发规范。 |

**当前代码基线**：工作区已完成八表更名、清单单件隔离与达长 RFC 纳入离线筛查，隔离回归 **394 项通过、零跳过**；上述新表与拉链归并架构均已定稿待下一步研发实施。
