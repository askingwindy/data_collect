# Maven 全模块实采与 118 份复核

**12 月 20 日补充。** Flink 的三份测试实现仍单列，[需求方确认单](需求方确认单.md)第 1 项列出两份供讨论。当前[单机样本](供给与产能验证.md#单机观测的起点)保留 33 件测试路径对照，核验实现深度时与普通源码分报。扫描整个模块只扩大找文件的范围，各文件独立计数。

2026-12-16 · 采购规范 §4、§6、§8、§9 · 内部 P0–P1 分析。面向双方的[技术评审稿](../原生代码长文采集与交付方案.html)与本报告分开。所有工作路径以下均相对 `work/reactor/`，实验材料保留在本机。

**结论**　已有单包基线的三个工程扩大到整棵发行源码树，只新增 1 份技术推荐。两个首次纳入的工程得到 5 份技术推荐，其中 3 份是测试。如果限于单个生产实现文件，五个项目合计仅新增 3 份。独立人审、许可履行、正式入选与交付回读仍未完成，当前入选 0 份，每上游真实净产量未知。

## 一、全模块如何实测

从上游发布标签取得完整归档，共 72,827,682 字节。按 [Maven 多模块机制](https://maven.apache.org/guides/mini/guide-multiple-modules.html) 静态读取根项目与各 profile 声明，递归核对所有物理 POM，再按最近的 POM 关联源文件。目录全扫，包含测试、样例和未由根 POM 引用的目录。未激活 profile、运行 Maven、执行被采代码或获取构建生成物。XML 作为配置单列，源码按脚本列明的后缀限定。

| 发行工程 | 根及 profile 可达 / 全部 POM | 源码类文件 | 失败 | 达长 | 既采同源 | 需逐件复读 | 新增技术推荐 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| [Byte Buddy 1.15.11](https://github.com/raphw/byte-buddy/tree/byte-buddy-1.15.11) | 9/9 | 1,290 | 0 | 7 | 7 | 0 | 0 |
| [Wicket 10.3.0](https://github.com/apache/wicket/tree/rel/wicket-10.3.0) | 32/36 | 3,407 | 7 | 4 | 2 | 2 | 0 |
| [jOOQ 3.19.16](https://github.com/jOOQ/jOOQ/tree/version-3.19.16) | 18/18 | 2,459 | 0 | 15 | 13 | 2 | 1 |
| [RocketMQ 5.5.1](https://github.com/apache/rocketmq/tree/rocketmq-all-5.5.1) | 19/19 | 2,292 | 1 | 2 | 0 | 2 | 2 |
| [Flink 2.2.2](https://github.com/apache/flink/tree/release-2.2.2) | 170/173 | 16,103 | 1 | 12 | 0 | 12 | 3 测试 |
| 合计 | 248/255 | 25,551 | 9 | 40 | 22 | 18 | 6 |

前三项匹配[上轮单包](300个上游实采与净留存.md)的相同发行点。分母为 3 个已有工程时，扩模块的边际技术推荐量为 1/3 件每工程。后两项没有同口径单包对照。五项是定向选择，不用 6/5 外推新项目的平均产出。保留 Wicket 最初的 404 和标签检索限流记录，改用实际发行标签后成功。

### 逐层对账

1. **发现与清洗**　按原始大小安排顺序，未据此拒收。≥64,000 字节有 218 份，40 份达长。较小的 25,333 份也全部尝试，其中 25,324 份成功，达长 0。2 份空文件和 7 份含替换字符的原件保留失败。合计成功 25,542 份、38,395,016 Token。暂用项目分词器对最终正文计数，≥32,768 为内部达长，另有 5 份处在 32,000–32,767。
2. **全文与来源**　对照 1,221 个去掉路径别名的历史正文，8 条历史记录没有可用清洗正文（BCEL 3、Jython 5），单列未知。15 份与历史正文直接全等。Byte Buddy 另 7 份从包内到原站的差异均可由 POM 包名重定位解释。在临时对照文本内仅将 `net.bytebuddy.jar.asm` 还原为 `org.objectweb.asm` 后，逐件全文相等。保留两侧原件，不将这个特例推广为通用替换。
3. **近重复与深度**　另用 731 份既有达长材料和本轮 40 份联查。全文全等 15 组，局部原文线索 1,432 对，其中 112 对达到内部提醒线。这里有历史之间的配对，不能以对数扣件数或当作交付重复率。自动队列另暂缓 jQuery、Scala 测试和大常量表，留下 15 份待审。为查误判，仍将 18 份全部定点复读。
4. **技术复核**　第三方分发副本排除 4 份（QUnit、jQuery、Netty 测试、Calcite SqlFunctions）。另 8 份暂缓，包括配置访问器、解析器模板与测试、两份 Calcite 派生、匿名化改变测试输入、重复搭建测试环境及常量表主导。6 份新增推荐共 **286,453 Token**，其中生产实现 172,861 Token，测试 113,592 Token。无新增交付。
5. **授权材料**　jOOQ 按 codegen 模块和文件头核对开源分支，另核 Commons Lang 声明范围。RocketMQ 与 Flink 逐件保留根许可、NOTICE 和文件头，另核实际捆绑内容、归属和修改提示。按 [Apache 许可第 4 节](https://www.apache.org/licenses/LICENSE-2.0) 核对具体分发条件。材料可得不表示授权义务已全部落实。

| 工程 | 原生文件 | Token | 复核证据 |
| --- | --- | ---: | --- |
| jOOQ | JavaGenerator.java | 101,476 | 元数据映射、输出类型调度、实际生成过程。区分生成器与生成产物 |
| RocketMQ | AdminBrokerProcessor.java | 35,220 | 管理请求分派及跨节点锁处理 |
| RocketMQ | MQClientAPIImpl.java | 36,165 | 消息发送、响应、回调与异常重试 |
| Flink | CheckpointCoordinatorTest.java | 37,125 | 检查点触发、失败和调度验证 |
| Flink | StateBackendTestBase.java | 41,880 | 状态后端契约、恢复与生命周期，依赖具体后端 |
| Flink | WindowOperatorTest.java | 34,587 | 乱序输入、时间推进和窗口行为验证 |

沿 Flink 的 `flink-table/pom.xml` 第 81 行另取 [Calcite 1.36.0 源码包和 POM](https://repo.maven.apache.org/maven2/org/apache/calcite/calcite-core/1.36.0/)。三个对应文件均达长，原字节与清洗后全文均不全等。SqlFunctions 说没有 Flink 特有修改，但与该依赖发行点有差异。SqlValidatorImpl 说明上游补丁和本地错误消息修改，SqlToRelConverter 增加 Flink 查询提示处理。保留一份排除、两份派生暂缓。这次补证不增加上游测量分母，未将依赖发行点断定为三件的精确复制起点。

## 二、固定 118 份的质量和授权复核

| 原队列 | 逐件复核 | 附条件技术推荐 | 质量暂缓 | 权利或隐私暂缓 |
| --- | ---: | ---: | ---: | ---: |
| 试采库 | 94 | 87 | 3 | 4 |
| 300 上游优先队列 | 24 | 21 | 0 | 3 |
| 合计 | 118 | 108 | 3 | 7 |

118 份共 18 个项目，冻结正文 6,636,225 Token，推荐组 5,911,286 Token。AI 读取原文、文件头、许可条款和关键实现路径，逐件核对来源证明范围、依赖、清洗改动和共用片段。未执行上游代码。301 条依赖线索中，同名关系不能确认动态调用。118 份内无完全相等对，仍须按来源、派生关系和更大范围的重合组继续核对。

| 暂缓对象 | 具体问题与下一步 |
| --- | --- |
| TypeScript 845、859、875 | 工厂包装与工具集合的重复结构和实现密度。逐段区分独立逻辑与样板 |
| pandas 130、PostgreSQL 346 | 追溯 PyDTA 通过 Statsmodels 移植的实现、WN 算法改写及原始条件 |
| CPython 613、TypeScript 848 | 核实个人路径的等效引用、Unicode 表和派生算法的适用声明 |
| Picocli CommandLine | 外部文章借用段需核授权，个人仓库引用需复查 |
| HSQLDB ParserDQL、Wicket Component | 混写邮箱和作者账号。保留必要归属，复核匿名化冲突 |

TypeScript 846 的历史 Node.js ESM 源码第 722–734 行与目标第 2688–2701 行逐句对应。补取 MIT 许可后改为附条件，仍需随附归属。HSQLDB 作者栏混写邮箱修复后，34 份相关正文重清洗，10 份达长，分档未变。ParserDQL 由 43,422 变为 43,419 Token，旧证据保留，新正文参与联合比较，暂缓结论保留。Flink 另有一份 Scala 测试的 URL 字符串被匿名化改义，单件隔离，不放宽所有 URL 的处理。

当时的试采库按原编号、正文路径、Token 核对 94 件，在历史表 `review` 追加 `reactor_followup` 意见 87 条附条件、7 条暂缓。未改历史结论或入选状态。24 件和本轮工程候选保留研究清单，不与试采库混写。两组 108 和 6 各答不同问题，不相加承诺交付量。

## 三、1,600 万条的供给约束

- [Flink 的 Central 目录](https://repo.maven.apache.org/maven2/org/apache/flink/)有 784 个直接子目录，其中 294 个带 Scala 构建后缀。与一棵发行源码树中的 173 个 POM 不能一一对应。不得把构建组合、组件或修订计作上游。
- [Apache 项目表](https://projects.apache.org/json/foundation/projects.json)的 1,525 条记录中，去掉标示退役或 Attic 后余 1,075 条。357 条填了语言，302 条列出 Java，归属 129 个项目管理委员会。对照 [仓库名录](https://projects.apache.org/json/foundation/repositories.json)的 3,231 个条目，63 条没有直接 Git 路径、1 条未匹配、24 条与 Maven 面板或新增工程同名、8 条缺发行号，余 **206 个待查仓库名，涉及 86 个委员会**。其中 Maven 77、Commons 24。仍有别名、历史路径、构建方式和项目族要核实，不能视为 206 个独立新工程。Calcite 已做三文件对照，仍未全树普查。
- 有 48 个静态可达模块满足已识别源码计数完整、无达长单件、主源码独立 Token 之和达门槛。按表中工程次序分布为 2、3、0、10、33。只做数值求和，未组合正文。先用 Byte Buddy agent 和 RocketMQ store 与甲方讨论原生连续性、目录、依赖和成分互斥，未确认前增量为 0。
- 每独立上游若最终回读净得 1、10、100 份，分别要覆盖 1,600 万、160 万、16 万个上游。即使每个上游稳定产出 100 份，当前名录也不足以证明目标可行。按每条 32,768 Token，最低正文规模 524,288,000,000 Token。生产天数还需用日净入包量单独验证。

**下一轮优先级**　P0 先拿生产实现、完整测试、同源变体、暂缓与未命中对照共同复验，解决许可随附、署名冲突和测试文件口径。P1 从未用作调参的仓库中按项目族分散选取，完整测量并保留零产及失败。优先验证 ActiveMQ、HBase、Jena 等候选的发行边界，再平行评估独立 C/C++、Rust 上游以及完整技术手册和工程讨论。分渠道统计每上游净回读量、字节成本和工时，消除跨渠道同源后再决定扩量。当前不承诺日期或机器数。

## 四、证据索引

| 相对路径 | 记录 |
| --- | --- |
| `collection/{network,projects,modules,items,module-capacity}.csv` | 网络、发行工程、模块、逐件原始和清洗路径、待讨论模块 |
| `audit/{incremental,priority}.csv`、`collection/incremental-reading.md` | 40 份去向、6 份技术推荐及 18 份原件复读的行号和具体依据 |
| `audit/{asm-relocation.tsv,cleaning-corrections.csv}` | 7 份改名差异与 34 份清洗更正 |
| `review/{review.csv,README.md,dependencies.csv,overlap.csv,validation.json}` | 固定 118 份逐件依据。验证文件记录抽取阶段，后续另向试采库追加了 94 条意见 |
| `screen/summary.json`、`verified-yield/{summary,history,items,overlap}.json` | 联合筛查及与已更正历史正文的增量对照 |
| `supply/{declared-java.tsv,java-crosswalk.csv,central/}`、`supply/calcite/comparison.csv` | 来源目录、仓库关联和 Calcite 文件差异，逐行证据在同目录 diff 文件 |

[复核命令](运行手册.md) · [工程审查](工程审查记录.md) · [优先级和未决事项](项目进度.md)
