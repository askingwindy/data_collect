# GitHub 获取架构升级方案

**固定提交的完整性。** 目录名本身不足以认定为生成物。核对模板配置、构建脚本及保留源码引用的同仓实现。旧原件只有路径、没有正文时，按固定树和 blob 核实来源。补回后的结果与未补原件的对照分开报告，均沿原号，不计新采。

## 按仓发现与分线采集

[第二轮离线核对](项目进度.md#第二轮整仓同件复核)用本机固定提交重建 90 份材料，另 8 个仓只有前置排除证据。该轮仅核对整仓规则，未重新下载，不能用机审净增推算 codeload 传输速度或 PR 合批收益。

**2026-12-27，整仓取件。** 分组默认用 codeload 流式解压固定提交，按 Git 树检查应保留的文件。图片等二进制素材按规则省略并留证，源文件中的图片引用按原文保留。若归档缺件或改写内容，改用同一提交的 Git 对象。显式选择 `selective` 时一次合取缺失的正文对象。根许可、许可链接和身份核验可能需要额外请求。整仓取消累计正文限制，资源不足按原号延期。下文早期设计中的整仓体积上限和默认传输方式以[运行手册](运行手册.md#单机采集速度对照)为准。

**2026-12-27。** 同仓库存与补页由持续运行的 PR 采集进程复用相同许可材料的短期扫描记录。交错提交按本地真实父边校验，缺失路径按 128 条一组读取 Git 树，逐路径核实内容。两项都不增加 GraphQL 调用或远程文件大小查询。失败仍按原编号留证。见[技术边界](系统分析与设计.md#同仓许可复用与合并历史校验)及[720 号隔离回放](项目进度.md#同仓许可复用与非线性合并回放)。

2026-12-26 起，[常规挖掘](../scripts/mining_daemon.py)只找仓库并记录可用的合并总量，保留旧候选。Repo 线固定提交取件，整仓入选且来源有效、未封仓后，PR 线先消费已核对本轮截止点的库存。没有可用库存和在途 PR 时才[按页发现已合并 PR](../datacollect/pr_refill.py)。截止后新合并的编号只推进游标，末页或低产时收口。历史归档仍可提供选仓线索。优先级只调领取顺序，两线共用质审和交付。见[运行手册](运行手册.md#仓库优先级与按需补页)。下文归档直接登记与独立 PR 盘点均为历史或专项操作。

### 详情批量与 Git 预取

分组 PR 在提交和树合取之后，先按原规则预筛，再从本地差异和目录树列出需要的文件。对仍持有的候选按批合取根许可，再按对象 ID 去重合取变更前后、末态和许可上下文所需文件，必要时另取许可链接目标。批量步骤只预热缓存，原号仍独立核实父边、变更范围、许可、正文和长度。

分组 PR 入口默认开启 Slim 和批量 Git。每页盘点最多返回 100 个编号，详情按同仓分批处理。计数完整时[按讨论量分批](系统分析与设计.md#同仓批量与单件前瞻)，每批最多 **20 条**，缺计数时自动领取上限降至 5。显式设置 `DATACOLLECT_PR_BATCH` 可覆盖自动领取上限，计数齐全的批次仍可拆成多次请求。提交与文件各取首屏 100 项，本地无法还原时从已有游标续查。关闭 Slim 后上限 10。Repo 进程每次只领一个仓，忽略共享的 PR 批量参数。

[2026-12-27 详情对照](项目进度.md#单机取件并发与批量对照)固定两仓各 60 个 PR 编号和提交。核齐计数另耗 6 点。三轮轮换中，每组均取全 120 件，续页 7 次，详情摘要一致。下表只含详情请求，不含 Git、清洗和出包。

| 同仓批量 | 带计数耗时中位数 | 带计数每轮点数 | 无计数强制批量单轮点数 |
|---|---:|---:|---:|
| 10 | 27.195 秒 | 19 | 19 |
| 15 | 22.136 秒 | 15 | 23 |
| 20 | 20.657 秒 | 13 | 25 |

同仓批量 Git 预取覆盖平台清单完整且符合取件条件的单提交和多提交 PR。单件前瞻则在本条组装完成后提前取下一条，与清洗、分词、机审和写入重叠。首采新仓可开前瞻，Git 对象齐全时先关。按[运行手册](运行手册.md#单机采集速度对照)比较同批最终验包耗时，另计 Git 拉取、失败重试和未知点耗。

## 预筛与实测预算

**2026-12-27。** 现行实现为五表、按仓分片。按[剩余 15 天预算](量产分布式部署与五表改造设计.md#剩余-15-天的供给和资源预算)，270 有效小时完成 1,600 万条需每有效小时约 59,260 条。下列额度示例沿用 12 月 26 日的 18 天、324 有效小时假设，当时每小时需约 49,383 条。更早的 40 天、11 表及六机方案也仅作演变记录。

1. [归档登记](../datacollect/gharchive.py)保留两端 SHA、已有 REST 计数、可获得的描述字节数与历史来源。缺失计数保持未知。归档不消耗 GraphQL 点数，仍需核原站当前状态。旧记录不自动回填。
2. [采集端](../datacollect/pipeline.py)的本地 Git 预筛默认关闭。显式开启后，先按已有证据检查，再复用[详情首屏](../datacollect/github_native.py)的真实零讨论计数，核单提交唯一父与变更路径。第二次检查不单独请求，不能抵扣已经消耗的首屏点数。字节估计只作诊断，预筛不以此排除长文。本轮六仓试验中，详情前检查 4 件、详情后检查 7 件，均未提前判退。
3. T7 两批 `candidates_detail.json` 中，A 有 62 件（59 短、3 杂项），B 有 28 件（短）命中旧 `local_git_prescreen`，这 90 件 `boundary_note` 均只有两个 SHA。相同输入在现规则下均无法据此提前退出。批查、缓存、续页和本地还原会改变实际请求，不能直接加 90 个请求或 90 点。
4. [同批与新仓](项目进度.md#供给与工期)分别耗 40/18 和 42/10 点/入选条。若每份预算按 5,000 点/小时计算，10～16 份只能支持 1.0125～1.62 点/净条。按实际授权可用预算核算，同一主体多凭据不直接相加。同机 `DATACOLLECT_HTTP_PACE_DIR` 的文件锁不能跨机协调。
5. 复测分别记归档发现、GraphQL 盘点、详情和重试。按[取件日志](运行手册.md#核对取件成本与回读净增)核算全程点耗，分出未知成本、Git 请求与字节数。旧盘点 30,004 PR/小时和回放吞吐都不能充当真网净入包速度。

### PR 按需取件与补查

[12 月 26 日两批真网](项目进度.md#按需取件与新仓上云复核)同批冷采 112 点，首屏 62、补查 16、文件续页 4、讨论续页 30。新仓已知 102 点，四项分别为 60、10、7、25，另 1 次代理断连未知。同批每千点入包 500 条，新仓至多 98.04 条。实际下载、待核和出包损耗必须一起核算。

- [取件](../datacollect/git_material.py)在分组模式下让两线共用同仓的 `git-grouped` 缓存。提交和树用[过滤拉取](https://git-scm.com/docs/git-fetch)。从差异和目录树列出变更前后、末态、祖先许可、Cargo 清单及必要说明，再按对象号显式批取。缺失对象不触发隐式联网，断网重建只读留存材料。
- 真网初试中，部分缓存已有提交却缺目标文件。对同一个缺失对象，去掉过滤仍只收到 32 字节空包。仅在显式取文件时使用 [`fetch.negotiationAlgorithm=noop`](https://git-scm.com/docs/git-config#Documentation/git-config.txt-fetchnegotiationAlgorithm)，同对象收到 507 字节包，解出 780 字节。普通提交和树继续协商，避免重复冷拉。命令失败的流量也要计入。
- [首屏](../datacollect/github_native.py)直接核平台提交和文件清单，避免用浅历史推断合流成员。缺页时仅将首尾、数量和单父链均匹配的线性链定位到首提交的父项。重命名只在模式与内容对象相同且新旧路径一一对应时合并。复杂合流、歧义或计数不符保留原站补查。讨论和关联 Issue 独立翻页。
- 按实际请求与响应点数核账。10 件一批时，增加两个清单且仍取 8 个评审线程，首屏实测 2 点。限制为 6 个线程后，后续线程由原有分页补齐。按同一授权主体汇总[GitHub 额度](https://docs.github.com/en/graphql/overview/rate-limits-and-query-limits-for-the-graphql-api)，多机不能直接相加凭据额度。

### 优化前对照

**大仓连续采集。** [六仓各 100 个 PR](项目进度.md#大仓连续采集与产能复核)，详情前检查 0 件，详情后具备条件并检查 37 件，两阶段提前退出均为 0。223 请求 223 点，其中首屏 60 点、Git 还原后补查提交和文件 135 点、文件续页 4 点、讨论续页 24 点。实际 49 条入包，4.55 点/条。135 次补查包括 111 次提交数不符、22 次文件数不符、1 次差异计算失败和 1 次提交数异常。22 次文件数不符中，Git 多出的路径数都正好等于平台标注的重命名数。需核对完整映射再评估可省点数。

大仓的 PR 也有冷拉成本。6 个整仓均未领取，仍接收 2,628.67 MiB Git pack。最大仓首次 1,800 秒超时，延长单次时限人工重取同样 6 个提交成功。成功包中至少 99.02% 的字节属于图片。后续对照见上方按需取件记录。[部分克隆](https://git-scm.com/docs/partial-clone)会按需拉取缺失对象。无网实测，仅存 tree 时可列路径和对象号，`ls-tree -l` 缺少 blob 时大小显示 `BAD`。

**收紧后真网复测。** [两轮新仓](项目进度.md#新仓分组压测与同批原件复核)各 100 条 PR，严格预筛均未提前跳过。新分组试验首屏 10 次 10 点，合并提交与文件首屏回退 5 点，讨论续页 3 点，另 10 个整仓 2 点。合计 20 点、机审入选 3 条，独立批配比未通过。历史 72 点包含 18 点重领，差额不全由查询调整产生。配置和计账见[运行手册](运行手册.md#极简双阶段挖掘与采集端本地-git-预筛配置)。

## 早期实测和架构提案

以下按各次试验时的配置记录。批量、缓存与并发以[现行取件参数](运行手册.md#单机采集速度对照)为准。

**2026-12-22 · [八仓续页并发实测](项目进度.md#四进程与八进程实采)。** 160 个不同 PR 共 50 次 GraphQL 请求。盘点 17 次已知 15 点、另 2 次未知，4 和 8 进程取件分别 16 和 17 点。按已知 48 点算，38 条内部回读平均至少 1.26 点/条，按双指标排重试算 16 条则至少 3 点/条。672 小时按每小时 5,000 点只容许 0.21 点/条。仅盘点已用 15 点，即使假设取件不扣点，仍超过本批 38 条的 7.98 点预算。扩大来源时要一并复测盘点成本和跨批净增。

**原交付目标。** 当时按 1,600 万条、40 天测算。仅在自产库内跨批、跨仓、跨产线查重，无外部历史库。下文 672 小时按预留 5 天、利用率 80% 假设折算。单机入口默认单路采集，[4 和 8 进程验证](运行手册.md#单机并发验证)按全组核算盘点与取件点耗，同一额度主体的预算不随进程数增加。云端 1+5 台分工仅为备选。

**2026-12-22 · [单机上线判定](运行手册.md#单机上线判定)。** Codex 提供两份选仓清单。单机默认用 GraphQL 核对原站身份、仓库状态和合并事实，用固定 Git 对象取材。`--zero-api` 的 `ls-remote` 只能确认远端提交，无法单独核实公开、非 fork、非镜像和仓库 ID，保留作取件对照。令牌池、瘦身和替代传输按实测再选。

试跑与常规盘点共用仓库 ID 和 PR 数量依据，续盘逐行读取已登记身份，选仓只取剩余额度需要的编号。单机按领取批次累计状态，不保留整轮结果明细。停机仍由单机入口在分页和批次之间处理，正在处理的对象按原记录核账。见[本机复验](项目进度.md#单机上线复验)。云端分工在取得服务器配置后确定。

**2026-12-22 · [本机固定批复验](项目进度.md#通用误判修复与长尾处理)。** 同一批 40 个 PR 内部回读增至 24 条，原件复用，未产生新的 GitHub 请求。长尾只影响对应样本，不据此封禁整个仓库。选仓看跨批去重后净增和实采点耗。`--project-yield` 的 `pending_review` 是历史状态，核对本轮排除和有效待办用[注册账报告](运行手册.md#本机放行检查)。

## 同页新路径排序

**2026-12-22。** [八仓同页对照](项目进度.md#本机八仓同页排序对照)使用真实盘点的 606 个可选 PR。原先只要有共同路径便在同档内后置，可能让小型公共说明文件影响新源码优先级，也可能让反复出现的大文件挤占名额。

[路径信号与排序](../datacollect/github_native.py)复用前四个路径及已测大小。保留抽查与文件分页成本优先顺序，每选中一个 PR 即刷新其余候选的未选文件字节。原大文件档按剩余字节重算，沿用 96,000 字节作排序参考。每页最多 100 条，不增加大小查询或持久表。常规盘点仍保留全部合格候选。

[指定页试采](../scripts/discover_github.py)在限额前排除前页重复编号，`prefix_duplicate_rows` 统计排除数。目标页游标循环时跳过异常仓。真实试验使用首页，异常翻页用离线用例验证。

本轮 16 次盘点请求已计 14 点，另 2 次未知。两组各 40 个 PR 合并后实取 54 个，8 次详情请求共 8 点。ripgrep、bat 首次超时后保留分页计数等轻量信息，未取得文件大小。合并点耗只用于本次实验记账。

## 本机续页与固定提交对照

**2026-12-22。** [四仓续页](运行手册.md#本机续页试跑)在前页只读身份、默认分支、编号和游标，每组最多 20 仓。盘点阶段 9 次请求，已知 8 点、另 1 次未计价。取件阶段 4 次请求共 5 点。40 件登记到 21 条回读至少 13 点，折合至少 0.619 点/条。只在本次指定每批 10 件，未开启 PR 瘦身。

同一批 40 个固定提交的详情另行只读复测。四组返回的逐件摘要相同。

| 盘点有分页计数 | 每批件数 | 请求数 | 续页数 | 已知点数 | 秒 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 否 | 5 | 13 | 5 | 13 | 23.599 |
| 否 | 10 | 9 | 5 | 13 | 16.248 |
| 是 | 5 | 8 | 0 | 8 | 15.795 |
| 是 | 10 | 4 | 0 | 4 | 10.656 |

有计数时，5 → 10 件使本组详情点耗减半，耗时少 32.5%。缺计数时扩大批次没有节省点数。当时保留默认 5，扩大前核对同仓详情分页和失败率。

本轮取件后修复了 [PR 盘点](../datacollect/github_native.py) 遇到 502/504 时的计数丢失。首次降级保留提交、评审线程、关联 Issue 数量，跳过文件差异，不依据缺失的文件数据判短。再次超时才退到最小清单。单独模拟首次 504，真实请求读取 axum 第二页，共 100 条都有计数，10 个固定提交全部一致。没有按新回退路径重采整批。

四组对照 38 点，补查计数 1 点，超时分支验证 2 点，合计另用 41 点。实采和对照共已知 54 点，另 1 次未知。证据在 `work/field/local.FRxUb1/deep/` 下的 `batches.jsonl`、`hinted.jsonl`、`counts.log` 和 `fallback.log`。见[按仓漏斗与净增试算](项目进度.md#四仓两页漏斗)。

## 新仓额度与产出

**2026-12-22。** [12 仓单轮](项目进度.md#许可复核与新仓试跑)使用常规 GraphQL 和固定提交 Git，未开启 Repo 零 API 或 PR 瘦身。800 条首屏 PR 中 620 条可选，限额取 40 条，加 4 个整仓。进程共 25 个 GraphQL 请求，其中 24 个已计价，首轮盘点到 PR 清单结束累计 16 点，取件另计 8 点。不能把进程累计值重复相加。另有独立选仓核验 1 点未计入试跑。窗口内额度读数发生重置，采用逐请求账而非前后余额差。

| 量 | 算法 | 结果 |
| --- | --- | --- |
| 每登记件已计价 | 24 / 44 | 至少 0.5455 点 |
| 每内部回读行已计价 | 24 / 17 | 至少 1.4118 点 |
| 全量需求 | 1,600 万 × 24 / 17 | 至少约 2,259 万点 |
| 目标每条预算 | 5,000 × 672 / 1,600 万 | 0.21 点，现有成本约为预算 6.72 倍 |

可优先验证同仓续页和更多 PR 共摊盘点成本。Fiber、Axum、Indicatif、urllib3 和 attrs 分别写出 5、4、3、3、2 条。先报后续页新增独立正文、同仓重合和净成本，再判断是否深挖。Vue、Prettier、spdlog 此轮各取 5 条均无成品，分别先查许可范围、前置损失和达长率。仅提速取件不能解决额度限制。后文早期预测与设计目标保留历史分母，排产以[新仓评估](项目进度.md#一千六百万条产能评估)为准。

## PR 固定提交许可取证

**2026-12-22。** Git 取件复用 PR 末态树遍历，按变更文件、保留补丁和评审片段的所在目录及祖先目录读取现有 `Cargo.toml`。未变更的清单只进 `license_manifests`，不计入交付文件和 Token。许可链接从同一提交的 Git 对象解析一次，保存链接和目标依据。目标缺失、越界或继续指向链接时保留待核。整仓继续核对原有文件。此次 PR 补证未扩展到 codeload 整仓模式。

[同批复测](项目进度.md#许可识别与同批复测)从原取件缓存补齐 10 条 PR 的 15 份 Cargo 声明及 10 个许可链接。5 条 clap 中 4 条恢复，另 1 条有第三方派生说明。未读取当前默认分支，未消耗新的 GitHub 点数。

## 阶段二已实现能力（2026-12-21）

在不改 11 张无外键 MySQL 表契约的前提下，已完成阶段二全部代码接线与离线验证（[`tests/test_stage2_fetch.py`](../tests/test_stage2_fetch.py)）：

| 模块 | 实现要点 | 兼容与安全边界 |
| --- | --- | --- |
| 令牌池与成本计量（[`github_auth.py`](../datacollect/github_auth.py)、[`http_client.py`](../datacollect/http_client.py)） | 支持单 `DATACOLLECT_GITHUB_TOKEN` 与多条目 `DATACOLLECT_GITHUB_TOKENS_FILE`（PAT / GitHub App RS256 JWT，基于已装 `cryptography` 签发并缓存安装令牌）。按剩余额度选令牌，暴露 `token_stats()` | 状态文件 `graphql.<hash>.json` 仅存额度与冷却时间，绝不落明文密钥；401/普通 403 权限拒绝不轮换；全部冷却时抛 `HostDeferred` |
| PR 详情瘦身与本地 Git 还原（[`github_native.py`](../datacollect/github_native.py)、[`git_material.py`](../datacollect/git_material.py)） | `DATACOLLECT_PR_SLIM=1` 先取最多 32 个提交和 32 个变更文件。两份清单完整时核验计数、唯一性和 HEAD，沿用平台顺序。缺页时尝试 Git 还原，无法核准则按单件补查。评审线程首屏至多 6 个，其余完整翻页 | 同仓 `REPO` 元数据缓存（TTL 默认 24h，`repository_id` 匹配时用 `REPO_LIGHT`）仅保存仓字段，不缓存 PR 列表，命中不刷新核验时间；PR 详情仍逐件取回和核对。盘点 502/504 降级标记 `lightweight_page=True` |
| Repo 零 GraphQL 路径（[`discover_github.py`](../scripts/discover_github.py)、[`git_material.py`](../datacollect/git_material.py)） | `--line repo --zero-api` 用 `git ls-remote --symref` 固定默认分支 HEAD（`graphql_cost=0`）；`DATACOLLECT_REPO_TRANSPORT=codeload` 流式读取 `tar.gz` 并校尺寸上限、根前缀、符号链接与根许可 | 根构建清单 `Cargo.toml`/`pyproject.toml`/`package.json` 辅助本地领域推断；默认保留 `git` 传输 |
| 生态离线目录（[`catalog_projects.py`](../scripts/catalog_projects.py)） | 除 Debian、Homebrew 外新增 `crates.io`、`PyPI`、`Go` 模块索引、`npm` JSON/NDJSON 解析与禁收词过滤 | 仅产出候选仓线索，实际来源与许可仍以固定提交原件为准 |

## Codex 选仓与程序采集

**2026-12-22，原 dev 保持停采。** 本地 Mac 上的 Codex 负责发现仓库、说明推荐理由和分析产出。保留 GitHub 搜索、GH Archive、Debian 和 Homebrew 等程序化来源。两种发现方式共用[仓库盘点入口](运行手册.md#codex-清单交接)，生产程序不逐条调用 Codex。当前默认单机、本机 MySQL、本地目录与 SSD 索引；[双清单小批试跑](项目进度.md#双清单小批试跑)使用独立空库。

| 交接清单 | Codex 优先寻找 | 采集程序负责核实 |
| --- | --- | --- |
| `repo-projects.csv` | 功能完整、源码与测试齐全、能按原生边界完整交付的工程 | 固定提交、目录与文件完整性、根及子目录许可。每仓最多一条，已登记仓不按新修订重复采集 |
| `pr-projects.csv` | 有持续合并记录、问题说明、实质评审、实现与测试改动的工程，兼顾不同模块 | 从原站分页盘点已合并 PR，核对提交、补丁、讨论及末态文件。按仓名和编号跨批去重，同仓异号分别保留并逐条检查 |

两份清单首列均为 `project`（`owner/repo`）。同一仓可以推荐给两条线。清单中的历史 PR 号、推荐理由和许可提示只供选仓参考。单机入口分别用 `--repo-projects-file`、`--pr-projects-file` 接收清单，各线独立盘点；清单不直接交给取件进程。可选[六机分工](系统分析与设计.md#仓库发现与六机分工)由 1 号机分线盘点并登记，2～6 号机从共享队列按仓取件，共享 MySQL 与 OSS。两线共用全局判重与质量检查。采用云端扩展后，Mac 离线时服务器仍可处理已登记任务。

**下一轮如何选仓。** 建议每天分线查看[按仓产出](运行手册.md#按仓和按页安排取件)，按实际净产出安排新仓探索，语言比例只在出包时处理。对照已处理数、达长数、内部回读数、待核原因及实际扣点。`daily_status.py --project-yield repo|pr` 在同一 CSV 增加 `status_counts`、`reason_counts`、`machine_reason_counts`、`machine_selected_languages` 四列 JSON，分别汇总候选状态、已记录原因类别、当前正文最新机筛原因及机审入选样本的主语言分布；不导出异常和审核证据原文。详情费用另加盘点费用，缺测单列。优先继续盘点有稳定产出的仓，反复遇到同类许可或署名问题时先核已有原件，保留新仓抽样。该节奏尚未启用。受控小试用 `--pr-per-project N --pages 1 --prioritize`（N 为 1～100）将每仓限制为首屏预筛和排序后的最多 N 条，抽查件计入上限；选择范围先固定，去重或登记失败后不补位。不保存完整盘点游标，不声明整仓盘点完成。普通模式的排序和单批大小仍不限制每仓总取件数。

[本轮真实漏斗](项目进度.md#正式格式试跑与漏斗)按 8 仓首屏 800 条、预估过短 234 条、可选 566 条、实际选取 40 条 PR 分列。限额分支累计首屏预筛原因，抽查仅计实际选取项。因限额未选的 526 条可继续盘点。后续选仓先看实际入选、待核原因与变更模块，同仓异号的高重合单列披露。

## 补充要求对选仓和取件的影响

**2026-12-21 需求复核。** 两线、单仓和组织不设比例。按可复核的产出安排选仓，不因某仓样本多就直接拒收。语言比例只在出包时控制，80% 以最终纳入的样本及其实际主语言复算。GH Archive、Debian 和 Homebrew 可发现同一个 GitHub 项目，不能将这些入口计为多个正文来源。

| 环节 | 当前代码与建议 |
| --- | --- |
| 仓级许可 | `github_native.py` 留存 SPDX 提示，`git_material.py` 核固定提交原件。缺根许可当前在取件阶段失败，尚未进入机审。区分证据未取全、有材料待识别、确认无授权。复用同一提交的证据，文件另有适用声明时单独核对 |
| PR 文件与补丁 | 超过默认单文件限制时可在取正文前标记省略。保留路径、大小、变更类型及原因，核查是否影响关键改动。不能因还剩两份文件就认定完整，也不能把合法删除判作缺失 |
| 成本反馈 | 按仓跟踪许可待核、文件省略、整条超限、平台取件上限及资源不足。先修复混计再依据原因调整取件顺序。避免为已留存的完整原件重复请求 |

以上调整建议尚未实施。见[补充规则的代码核查](项目进度.md#补充规则的代码核查)和[工程差异](代码修改与量产收敛清单.md#补充要求与实现差异)。

## 盘点与详情的仓库身份

2026-12-21 [停采审查](项目进度.md#静态审查与原件核对)。同名仓库删除后重建，PR 编号也可能重用。直接登记时，[盘点脚本](../scripts/discover_github.py)把已取得的仓库 ID 写入候选的 `boundary_note.repository_id`。首次登记保留原绑定，502/504 轻量页即使缺少子项计数也保存 ID。CSV 清单字段不变，没有盘点 ID 的对象沿用原有规范名、PR 号、合并事实与固定提交核验。

[详情处理](../datacollect/github_native.py)在解析提交和调用 Git 之前逐条核对仓库 ID。批量结果中不符的条目不加入当批 Git 预取名单，单条补查也执行同一判断。失败留在原编号，其他条目照常处理。成功取件保留详情中的仓库 ID。没有为这项核验增加请求。

首屏优先级计算排除 PR 翻译数据。启用参考包时也排除其拒收路径，避免仅凭被剔除文件的大小排到队首。按文件总数得到的信号仍只用于排序。原 8 仓已知 88 点除以参考包回读的 42 条 PR，约 2.10 点/条。此处分摊含整仓盘点与取件，未计另取的历史 Repo，不代表新一次实采成本。

## 本轮盘点变更

2026-12-21，首次盘点保留原有短件预筛信息。若 502 或 504 且允许重试，原游标改取 PR 编号、合并时间、头提交和分页信息，去掉增删、改动文件和讨论连接。缺测量的对象保留，由详情正常取全。仓级 `licenseInfo.spdxId` 留作初筛线索。没有真网复测，未改授权、冷却和提交成员核验。后续成本对照以相同批大小的 Tokio 100 条及五仓固定样本为准，分别报告全程和详情费用。

## 同批回读与实际扣点

2026-12-21 停采回放。沿用[新仓实跑账](项目进度.md#为什么每条至少消耗-440-点)，盘点 16 点、详情 72 点，另有 1 次盘点未定价、3 次中断尝试缺完整计量。以下只按已知点数计算，分母是内部回读数。没有新增 GitHub 请求，也没有实测新的扣点。

| 条件 | 已知总点数 | 每条回读点数 | 相对实跑 |
| --- | ---: | ---: | ---: |
| 已有实跑 20 条 | 88 | 4.40 | 基准 |
| 费用完全不变，同批修复后 52 条 | 88 | 1.69 | 单条低 61.5%，总点数不变 |
| 若发生相同中断且能复用已绑定双件，仍为 52 条 | 约 67 | 1.29 | 单条低 70.7%，总点数低 23.9% |

**恢复边界。** 742 的尝试编号 871 所记录的 22 点是历史计费。隔离试验在完整绑定原件和许可后模拟中断，恢复到组装入口时同一原件与许可摘要匹配，0 次重新取件、0 次重新上传。未追认历史尝试 789 的孤件。约 21 点仅指再次遇到类似中断时可能避免的重复文件翻页，仍需共享首屏。若在两件完成绑定之前中断，或全程没有中断，不能计算这笔节省。

**排仓边界。** 以历史详情费用、未定价请求和实际回读排序。旧实跑 6 个零回读仓占 79/88 点，套用回放结果只剩 3 仓占 13/88 点。Wails 仍需 53/11 ≈ 4.82 点/条。原清单首批可后移的 26 个文件续页与恢复试算存在重叠，不能相加。按仓报表不含盘点，必须另加。未实测新仓分布前，不能承诺总额下降。单账号 672 小时承担 1,600 万条所需的 0.21 点/条仍不满足。

[四项修复、全对穷举和未收敛项](项目进度.md#四项-p0-同批离线回放)列出完整分母。相同 122 份正文上，46 和 30 桶都只提名了 12/50 对达阈关系，漏掉 38 对同仓跨线关系。下节保留早先的已提名样本对照。

## 停采下的额度与签名改造

2026-12-21，本轮仅改代码、隔离库和离线证据，原 dev、原件与七批包保持只读。先将 PR 提交的父项改从已核验的固定 Git 提交对象读取，取消每提交一个 `parents` 嵌套连接；提交成员、顺序、完整 PR 文件清单和讨论仍由原站分页核实，不能用普通 `base..head` 推断平台清单。首屏提交最多 100 项，按现有提示缩小。节点减少和请求次数预演不冒充真实扣点节约。

签名先审现有 454 份正文的 46 桶：常规比较共提名 861 对，仅骨架通道提名 113 对，逐对精确全文复核未发现达阈关系，无未测对象。代码已移除骨架 16 桶，保留整篇 14×4 逻辑和最多 32 个片段（16 分片）；15 份真实正文两种保留载荷与旧实现逐字节一致，18 对受控达阈样例全部提名。目标是消除已测的无效提名和骨架计算、存储，不能按桶数声称节省 70%；实际索引骨架占 116,224/450,368 字节（25.8%）。该对照只约束已被旧索引提名的关系，不能证明全局召回。421 项隔离回归通过，原 dev 索引不切换；未来切换须从最终正文显式重建索引与待归并签名，不保留旧布局解析或自动放行旧热桶。163 PR 的嵌套展开预演为 827→318，不是实际点数；8 个固定 PR 的完整材料与原件一致。详见[证据与边界](项目进度.md#额度与签名离线改造)。

## 实施结论与原提案修正

**停采复核。** 8 仓盘点 16 点、详情 72 点。除 Wails 外 143 个 PR 用 21 点详情。六个零回读仓占全部已知成本 79/88。按原清单重排预计首批少翻 26 页，不能折算为全量净节约。先验证完整原件重用和单仓有效回读，再评估扩大取件。见[逐仓费用和证据限制](项目进度.md#为什么每条至少消耗-440-点)。

**2026-12-21 19 时新仓实跑。** 冻结架构，本轮没有更换数据源、存储和交付格式。用空余查询位置补测大小，页内优先较少续页且路径分散的长件。两组 168 件中 20 条内部回读，已知盘点 16 点、取件 72 点。Wails 占取件 51 点，含中断和恢复。次组 61 个 PR 已知共 17 点、12 条回读，全部来自同一仓。详见[实测与成本下限](项目进度.md#三项-p0-与新仓实跑)。以下固定样本详情对照用于解释单环节耗点。

**2026-12-21 五仓对照。** 同批内按盘点计数调配首屏请求量，优先覆盖只差少量条目就能省一次续页的连接。固定五仓 100 条 PR 同一提交，每批 10 条的详情实测从 27 点降至 12 点，续页从 17 次减至 0，摘要一致。每批 20 条同样 12 点。首轮连接展开从 456 增至 556，说明单看首屏大小不能判断总成本。结合 GH Archive、已登记身份、历史产出和本地生态目录离线排仓，保留新仓抽样。按[同批结果与高重合风险](项目进度.md#交付复核与取件优化)核算有效供给，不能只按机审通过数推算。

**2026-12-21 真网复测。** 固定 Tokio 100 条 PR 的详情查询，每批 5、10、15、20 条分别为 20、10、9、10 点，四档内容一致。15 条一批在这组耗点最低，20 条一批耗时最短。其他仓的长讨论、分页和断网成本仍需实测，当时默认保持 5。GH Archive 实读 1 个 UTC 小时，获得 2,750 条 PR 线索。实际登记、取件失败与内部回读见[实跑记录](项目进度.md#两线真网运行与风险)。

**P0 完全停采期间的复验。** 新增按仓产出清单、页内优先排序、分批成本预演和人工抽样核对工具。5 仓 500 个 PR 中，修正代码语法误判后机审拟通过 123 个。按同一规则比较每仓先取 20 件，拟通过 40 → 54，全部候选处理完的总数不随排序变化。每批 5 至 20 条的对照限于本地预演，实际扣点和新仓召回率待验证。查看[结果](项目进度.md#合格率与取件成本复验)与[取件安排](运行手册.md#按仓和按页安排取件)。

2026-12-21，以 `138b9a9` 为本轮实现对照。下方折叠区保存最初提案及当时估算。执行、数据和验收分别以[运行手册](运行手册.md#按小时发现候选)、[本轮对照](项目进度.md#面向千万条的取件与登记优化)和[系统分析与设计](系统分析与设计.md#两条产线的交付判断)为准。未改 11 表结构或交付字段，未恢复实采。

| 关键判断 | 本轮处理和依据 |
| --- | --- |
| 以实际扣点核算 | GitHub [主额度估算](https://docs.github.com/en/graphql/overview/rate-limits-and-query-limits-for-the-graphql-api)按展开连接所需请求数计算，节点上限另计。不能按 429 个节点直接折成每 PR 点数。历史 Tokio 100 条冷启动已从 238 点降到 20 点。按原站盘点计数调整详情首屏，500 条回放连接展开量降低 68%，实际扣点待测。当时默认同仓 5 条，开放 1 至 20 条对照，逐次记录返回点数及缺失情况。继续由原站核对提交、文件和讨论，Git 批量读取提交与目录 |
| 降低整仓盘点和数据库往返 | 每页合查最多 20 个仓，按页登记、同步清单、保存进度。直接登记的整仓可在 1 小时内复用核验信息。固定提交仍走 Git。10 仓本地对照中，`jqlang/jq` 的 Git 树 440 个路径，归档 434 个非目录项，少 5 个按 [export-ignore](https://git-scm.com/docs/git-archive#_attributes) 排除的路径和 1 个子模块。按路径筛选后 399 与 394 份文件不同，故未以打包下载替换 Git |
| GH Archive 只做发现 | [公开事件字段有过缩减](https://github.blog/changelog/2025-08-08-upcoming-changes-to-github-events-api-payloads/)，按[合并动作或明确合并标志](https://docs.github.com/en/rest/using-the-rest-api/github-event-types#pullrequestevent)识别线索。按小时流读、独立续跑、按原业务键登记。提案的行数与评论预筛用已有 500 个 PR 的原件近似回放，以行内评审代替归档评审评论数。预判过短 121 个，按现有抽样保留 3 个，剩余 118 个中含 10 个达长且机审拟通过的 PR。该对照没有使用真实 GH Archive，保留现行原站末态大小预筛与抽样，不按稀疏事件或作者类别硬删 |
| 实际可用额度与有效产量 | 同一用户多个 PAT 共享主额度，沿用既有凭据和冷却机制，未增加轮换凭据或 GitHub App 授权池。按[平台使用条款](https://docs.github.com/en/site-policy/github-terms/github-terms-of-service#h-api-terms)核实可用预算。40 天预留 5 天、有效时间 80% 对应 672 小时，每小时 5,000 点对应 336 万点。净合格率假设 20% 时，1,600 万条要求每候选全程平均不超过 0.042 点。两次内部回读净增、独立人工抽检与采购验收分别报告 |

<details>
<summary>原提案全文，保留最初假设、分阶段建议和待验证指标</summary>

更新于 2026-12-21。本方案基于 [研发规则](../AGENTS.md)、[系统分析与设计](系统分析与设计.md)、[项目进度](项目进度.md) 及现行代码基线 `9b36bae`，聚焦解决**千万级原生代码长文采集阶段最核心的硬瓶颈——GitHub GraphQL 额度与上游发现吞吐**。

> **状态说明**：本文件为待实施的全量架构升级设计，尚未改动现行代码、11 张 MySQL 表结构、既有本机 dev 账本或已回读样包。严守“禁止过度安全防控”与“版本管理只用 Git”两条硬规则，不引入管理后台、外部消息队列或新建数据库表。

---

## 一、问题诊断与硬账本

### 1.1 为什么现有获取架构撑不起千万级目标

经过前三阶段瘦身与优化，下游吞吐瓶颈已经打通（单进程模拟出包 **~15.7 条/秒**，高于 40 天五机全量所需的 6.61 条/秒；46 桶归并百万签名仅 ~25 秒；离线机审通过率已从 3.4% 提至 22.4%）。当前唯一卡死放量的墙在**上游 GitHub GraphQL 额度**：

| 指标 | 现行实测 / 约束 | 放大到 1,600 万条的缺口 |
| --- | --- | --- |
| PR 详情取件消耗 | Tokio 100 PR 消耗 **139 次请求 / 238 点**（含批查预取） | 叠加预筛跳过 ~40–50% 短件、按乐观 22.4% 通过率算，每成品仍需约 **6 点** → 全量约 **9,600 万点** |
| 单主体 GraphQL 额度 | 5,000 点/小时（40 天满跑仅 480 万点） | 单账号 40 天满跑仅够 **70–80 万条**（不到 1,600 万的 5%）；672 有效小时跑完需持续 **~14.3 万点/小时** |
| Repo 盘点与取件 | 每次 Repo 盘点与取件仍调用 GraphQL `REPO` 查询 | 扩展到几十万公开仓库时白白消耗大量 GraphQL 点数与配额 |
| PR 盘点与预筛 | 逐仓翻 `pullRequests(first:100)` + `_blob_sizes()` 额外查文件大小 | 盘点上亿历史 PR 本身就需要数百万次 GraphQL 请求 |

### 1.2 现行 GraphQL 扣点过高的代码根因

GitHub GraphQL 的计费公式是**按查询声明的 `first:N` 上限静态预扣点**（各嵌套 connection 上限累加后除以 100 向上取整），**不按实际返回条数扣点**。

核对当前 [datacollect/github_native.py](../datacollect/github_native.py#L270-L312) 的 `PULL_FIELDS`：

```text
单条 PR 静态声明节点上限：
  comments(first:100)                                        = 100
  reviews(first:100)                                         = 100
  files(first:100)                                           = 100
  commits(first:12) × parents(first:1)                       =  12
  reviewThreads(first:8) × comments(first:10)                =  80
  closingIssuesReferences(first:1) × (timeline 4 + comments 32) = 36
  PR 自身节点                                                 =   1
  ------------------------------------------------------------------
  单条 PR 静态配额                                           ≈ 429 节点（~4.3 点）
  外加每批 _repository() 重复携带 repositoryTopics(first:100) = +100 节点（+1 点/批）
```

即使一个真实 PR 只有 3 条评论、2 条评审、4 个文件、0 个关联 Issue，GitHub 仍按 **429 个节点**静态扣费；同时本可从已拉取的本地 Git 裸库直接算出的 `commits`（12）和 `files`（100）也在 GraphQL 中重复付费拉取。

---

## 二、升级后的总体获取架构

核心思路：**把能离线和本地算的全部移出 GitHub API，把 GraphQL 压缩到“只取 Git 仓库里不存在的平台讨论与合并事实”的极简最小集，并用合规多授权池横向扩容。**

```mermaid
flowchart TD
  subgraph 发现层_零API["1. 发现与预筛层（零 GitHub API）"]
    GHA["GH Archive 公开小时归档<br/>data.gharchive.org/*.json.gz"] --> PR_PRE["离线筛已合并 PR<br/>去机器人 / 按规模预筛 / 1% 抽审"]
    ECO["生态包索引 + GH Archive<br/>Homebrew / Debian / PyPI / crates.io / Go / npm"] --> REPO_LIST["原创公开仓清单"]
  end

  subgraph 队列层["2. 现行 MySQL 11 表任务队列（无 DDL 变更）"]
    PR_PRE --> DB[("data_source_registry<br/>data_candidate")]
    REPO_LIST --> DB
  end

  subgraph 取件层["3. 双线分工取件层"]
    DB -->|"Repo 线（零 GraphQL）"| GIT_REPO["git ls-remote 拿固定 SHA<br/>codeload tar.gz / --depth=1 拉整仓<br/>本地 README+清单推领域"]
    DB -->|"PR 线（代码走 Git）"| GIT_PR["同仓批量 git fetch<br/>+refs/pull/N/head（≤100 条/次）<br/>本地算 commits / diff / changedFiles / LICENSE"]
    DB -->|"PR 线（讨论走极简 GraphQL）"| GQL["紧凑 Alias 批查（10–20 PR/次）<br/>仅取合并事实/描述/讨论/评审/Issue 引用<br/>同仓 REPO 元数据缓存"]
    POOL["合规多 Token / GitHub App 授权池<br/>按令牌独立限流与自动切换"] --> GQL
    GIT_PR --> MERGE_MAT["合并组装原件 JSON"]
    GQL --> MERGE_MAT
  end

  subgraph 下游主链["4. 现行两线下游主链（零破坏复用）"]
    GIT_REPO --> PIPE["assembly 组装脱敏 → Qwen2.5 分词 ≥32K<br/>→ SHA-256 原子登记 → 46 桶 5 词判重<br/>→ 仓级许可与机审 → 流式出包 → DataTrove 独立复验"]
    MERGE_MAT --> PIPE
  end
```

### 升级前后点数与能力对比（目标值）

| 环节 | 升级前 | 升级后目标 | 节省比例 |
| --- | --- | --- | --- |
| **Repo 线发现与取件** | GraphQL 盘点 + GraphQL `REPO` 查询 | 生态索引/GH Archive + `git ls-remote` + `codeload`/Git | **100% 归零** |
| **PR 线盘点与预筛** | GraphQL `pullRequests(first:100)` + `_blob_sizes()` | GH Archive 离线事件流解析与预筛 | **100% 归零**（存量补漏才按需用 API） |
| **PR 线详情取件** | ~429 节点/PR（~2.4–4.4 点/PR，含 commits/files 与重复 topics） | ~70–80 节点/PR（**~0.5–0.8 点/PR**，批查 10–20 条） | **节省 75%–85%** |
| **单授权主体有效产能** | ~800 合格 PR/小时（按 22.4% 通过率） | **~4,000+ 合格 PR/小时**（同等额度 5× 放大） | **5× 提升** |
| **多主体扩展能力** | 硬编码单一 `DATACOLLECT_GITHUB_TOKEN` | 多 Token + GitHub App Installation 自动池化 | **线性扩展** |

---

## 三、四大改造模块详细设计

### 模块一（P0）：PR 线 GraphQL 瘦身与 `commits/files` 下沉本地 Git

**目标文件**：`datacollect/github_native.py`、`datacollect/git_material.py`、`datacollect/store.py`、`datacollect/pipeline.py`

#### 1.1 精简 `PULL_FIELDS` 与按需续页策略

从 GraphQL 移除 `commits` 与 `files` 两个高节点 connection，改为取标量提交指针，并将讨论/评审的首轮 `first:N` 压至贴合真实长尾中位数的紧凑值：

```graphql
# 升级后单条 PR 首轮查询（静态节点 ≈ 70–75，仅为原来的 1/6）
{
  id number title body author{login} createdAt closedAt
  state merged mergedAt
  baseRefOid headRefOid mergeCommit{oid}
  changedFiles
  commits{totalCount}
  comments(first:15){totalCount pageInfo{hasNextPage endCursor} nodes{id author{login} createdAt body url}}
  reviews(first:10){totalCount pageInfo{hasNextPage endCursor} nodes{id author{login} createdAt body url commit{oid} state submittedAt}}
  reviewThreads(first:6){totalCount pageInfo{hasNextPage endCursor} nodes{id comments(first:5){totalCount pageInfo{hasNextPage endCursor} nodes{id author{login} createdAt body url path originalCommit{oid} diffHunk}}}}
  closingIssuesReferences(first:5){totalCount pageInfo{hasNextPage endCursor} nodes{id number title body author{login} url repository{nameWithOwner isPrivate}}}
}
```

- **点数精算**：`1 + 15 + 10 + (6 × 5) + 5 = 61 节点/PR`（加上标量字段约 65–70 节点）。
- **关联 Issue 零浪费**：首轮**不预查** `timelineItems` 和 `issue.comments`（绝大多数 PR 为 0 个关联关闭 Issue，原方案每条白扣 36 节点）。仅当 `closingIssuesReferences.nodes` 非空时，才对实际返回的 Issue 用 `node(id:...)` 补查 `timelineItems(itemTypes:[CLOSED_EVENT])` 与 `comments`。
- **超长讨论无损续页**：凡任一 connection 返回 `hasNextPage == true`，沿用现有 `pages()` 用 `first:100` 翻页取全，保持**完整性零妥协**。
- **同仓 `REPO` 元数据缓存**：
  - 将 `REPO` 查询（含 `repositoryTopics(first:100)`）从每次 `_repository(project, numbers)` 批查中剥离；
  - 同一进程内按 `project` 缓存 `repo_meta`（`id / nameWithOwner / isPrivate / isFork / isMirror / description / topics`），并在工作根目录 `work/<mode>/repo-meta/<owner>/<name>.json` 落只读缓存（TTL 如 24 小时），批量详情查询只带轻量字段 `repository(owner:$o,name:$n){ id nameWithOwner isPrivate isFork isMirror }`（0 嵌套节点）。
- **扩大 Alias 批查窗口**：
  - 将 `PR_BATCH` 从 `5` 提升至可配置项 `DATACOLLECT_PR_BATCH`（默认 `10`，上限 `20`），同步在 [store.py](../datacollect/store.py#L331) 的 `claim_batch(..., pr_limit=...)` 中支持一次领取同仓最多 `PR_BATCH` 条待采 PR，让 `prefetch_details()` 与 `git.prefetch()` 一次覆盖整批。
  - 10 条 PR 一批总静态节点 ≈ **650 节点 ≈ 7 点/批（0.7 点/PR）**。

#### 1.2 本地 Git 裸库还原 `commits` 与 `changedFiles` 的精确设计

不再向 GraphQL 索要 `commits` 节点列表和 `files` 列表，改为由 [git_material.py](../datacollect/git_material.py) 在本地裸库计算并交叉核验：

1. **前置本地限额校验**：先核对 GraphQL 返回的标量 `commits.totalCount <= 250` 与 `changedFiles <= 3000`，超出直接抛 `PullLimit('over_limit', ...)`，不做 Git 计算。
2. **对象预取与可达性保证**：
   - 优先沿用 `git.prefetch(numbers)`（`+refs/pull/<N>/head:refs/cache/pull/<N>`）批量预取同仓 PR；
   - 根据 PR 的 `baseRefOid`、`headRefOid` 和可选的 `mergeCommit.oid`，调用 `ensure_pr_history(base_oid, head_oid, merge_oid, expected_commits)`：
     - 拉取 `head_oid` 时按 `depth = min(expected_commits + 4, 260)` 一次性确保整条 PR 提交链及第一父提交可达，并同时获取 `base_oid`（及需要时的 `merge_oid`）。
3. **提交链还原（`commits`）**：
   - 使用 `git rev-list --reverse --topo-order <base_oid>..<head_oid>`（若 `base_oid` 与 `head_oid` 之间存在共同祖先 `M = git merge-base <base_oid> <head_oid>`，等价于 `M..head_oid`）；
   - 读取每个 commit 的完整头（`oid`、`parents`、`message`）；
   - **一致性门禁**：
     - 还原出的提交末项必须等于 `headRefOid`；
     - 还原出的提交数必须等于 GraphQL 的 `commits.totalCount`；
     - 若因 rebase/history rewrite/merge-base 不可达导致无法在本地唯一还原（例如 GitHub 已清理 `baseRefOid` 对象或浅历史截断），**自动单条降级回退到 GraphQL 补查该 PR 的 `commits` 与 `files`**，绝不静默丢数据或错算。
4. **净变更文件清单还原（`changedFiles`）**：
   - 使用 `git diff --name-status -z --no-renames --ignore-submodules=none <base_oid>...<head_oid>`（三点语法，等价于 `merge-base(base, head)` 到 `head` 的净变更，与 GitHub PR Files 页口径完全一致）；
   - 映射 Git 状态码：`A -> ADDED`、`D -> DELETED`、`M/T/C -> MODIFIED`；
   - **一致性门禁**：还原出的净变更文件总数必须严格等于 GraphQL 标量 `pr['changedFiles']`；若出现罕见偏差（如 GitHub 计算 PR diff 时的特殊 merge-base 规则差异），同样**单条降级回退到 GraphQL 补查该 PR 的 `files`** 并记录降级计数供监控。
5. **保持 `assembly.py` 零改动**：`git_material.py` 输出给 `source['commits']` 和 `source['files']` 的数据结构与现行格式完全一致，`assembly.py`、`sample.py`、`machine_checks.py` 与 `audit_rebuild.py` 无需改变契约。

---

### 模块二（P1）：Repo 线彻底脱钩 GitHub API（GraphQL 消耗归零）

**目标文件**：`scripts/discover_github.py`、`scripts/catalog_projects.py`、`datacollect/git_material.py`、`datacollect/github_native.py`、`datacollect/assembly.py`

#### 2.1 多生态零 API 仓库发现

扩展 [scripts/catalog_projects.py](../scripts/catalog_projects.py) 的离线目录提取器，统一输出标准 `owner/repo` 列表（去重、规范小写、过滤 `NON_ENGINEERING` 与 `PROHIBITED`）：

- **已有**：Homebrew (`formula.json`)、Debian `Sources` 索引；
- **新增**：
  - **GH Archive 活跃仓提取**（见模块三，从 `PushEvent`/`CreateEvent`/`ReleaseEvent` 按星标/活跃度提取非 Fork 原创公开仓）；
  - **主流语言包索引**（按需分批接入）：crates.io (`db-dump.tar.gz`)、PyPI 元数据快照、Go Module Index (`index.golang.org`)、npm registry、Libraries.io / deps.dev 公开数据集。

#### 2.2 零 API 固定提交解析（替代 GraphQL `inventory --line repo`）

- 对 Repo 线盘点，不再调 GraphQL `repository { defaultBranchRef { target { oid } } }`；
- 改用 **`git ls-remote --symref https://github.com/<owner>/<repo>.git HEAD`**：
  - 直接返回 `HEAD` 指向的默认分支与 40 位固定 Commit SHA；
  - 不占 REST/GraphQL 额度；
  - 遇到私有仓（返回鉴权提示，因 `GIT_TERMINAL_PROMPT=0` 直接失败）、已删除/404、空仓（无 HEAD）时，单条记失败原因跳过；
  - 注意：`git ls-remote` 无法直接获知 `isFork` / `isMirror` / `isArchived`，因此：
    - 来自 GH Archive 的仓在离线阶段即可直接读取事件的 `fork` / `public` 属性；
    - 来自包索引（Homebrew/Debian/crates.io 等）的均为上游公式/包主页，本身极少为无意义个人 Fork，另在拉取后的 `assembly` / 机审与 46 桶全局判重中兜底过滤镜像与副本。

#### 2.3 `codeload` tarball 优先直拉与体积保护

- Repo 取件支持两种零 API 传输通道（默认优先 `codeload`，失败或需 Git 元数据时回退浅裸库）：
  1. **通道 A：`https://codeload.github.com/<owner>/<repo>/tar.gz/<sha>` 流式解压读取**
     - 单次 HTTPS GET 即得固定提交全树，无需初始化本地 `.git` 裸库（节省本地磁盘与对象解包开销）；
     - 强校验 gzip/tar 完整性（流结束标志）、单一根目录前缀、硬上限保护（如压缩体 ≤ 128 MiB、展开有效文本 ≤ 512 MiB，超限记 `over_limit` 不 OOM）；
     - 流式边读边按 `source_filter.path_reason()` 跳过二进制、图片、依赖、锁文件与生成物，内存仅保留有效文本文件与 `LICENSE*` 文件。
  2. **通道 B：`git fetch --depth=1` 裸库读取**（保留现有 [git_material.py](../datacollect/git_material.py#L67) 实现作为回退及共用 PR 裸库缓存的仓）。
- **脱离 GraphQL 后的 `domain` 推断**：
  - Repo 线现行 [assembly.py](../datacollect/assembly.py) 在没有 `description`/`topics` 时已支持从根目录 `README` 前 4,096 字节推断 `domain`；
  - 补充从根构建清单（`Cargo.toml` 的 `description`/`keywords`、`package.json` 的 `description`/`keywords`、`pyproject.toml`、`go.mod`）提取项目描述与关键词，进一步提高离线领域归类准确率（且补充规范 §5 明确分类偏差不判退）。

---

### 模块三（P1）：PR 线接入 GH Archive 离线发现与预筛（盘点 API 归零）

**新增文件**：`datacollect/gharchive.py`、`scripts/discover_gharchive.py`

#### 3.1 数据源与流式消费设计

- **数据来源**：公开免费的 `https://data.gharchive.org/YYYY-MM-DD-H.json.gz`（按 UTC 小时切分，支持指定日期区间 `--from 2024-01-01 --to 2026-12-20` 或本地已下载目录 `--local-dir` 离线消费）。
- **单遍流式处理**：逐行 gzip 解压读取 NDJSON，内存占用恒定（<100 MiB），每处理完一个小时文件原子更新进度文件 `--state`（按 `YYYY-MM-DD-H` 记完成位点），中断无缝续跑。

#### 3.2 离线筛选与预筛规则

仅处理满足以下条件的 `PullRequestEvent`：

1. **合并与公开硬门槛**：
   - `event['type'] == 'PullRequestEvent'`；
   - `event['public'] is True`；
   - `payload['action'] == 'closed'` 且 `payload['pull_request']['merged'] is True`；
   - `payload['pull_request']['base']['repo']['fork'] is False` 且 `archived is False`（从事件内嵌 repo 对象直接过滤 Fork/归档仓）；
   - 项目名通过 `project_name()` 且不命中 `PROHIBITED` / `NON_ENGINEERING`。
2. **过滤低质机器人 PR**：
   - 过滤已知自动化依赖更新/同步机器人账号发起的 PR（如 `dependabot[bot]`、`renovate[bot]`、`pre-commit-ci[bot]`、`allcontributors[bot]` 等，`author.type == 'Bot'` 且无人工评审评论），减少无效消耗。
3. **离线规模预筛（替代 GraphQL `_blob_sizes()`）**：
   - 直接读取 `pull_request` 自带的免费整数字段：`commits`、`changed_files`、`additions`、`deletions`、`comments`、`review_comments` 及 `len(body)`；
   - **超限跳过（`over_limit`）**：`commits > 250` 或 `changed_files > 3000`；
   - **极短跳过（`likely_short`）**：结合现行 500 条实测标定极保守下限（例如 `changed_files <= 2` 且 `additions + deletions <= 80` 且 `comments + review_comments <= 5` 且 `len(body) <= 2048` 且 `commits <= 2`），同时保留 **1% 确定性抽样（`audit`）** 进入队列持续监测漏筛率；
   - **高价值优先队列（可选分级输出）**：可按预估信息量（如 `additions + deletions >= 300` 或 `changed_files >= 5` 或 `review_comments >= 5`）优先投喂高星/白名单许可仓的 PR。
4. **顺手产出 Repo 线高质量仓清单**：
   - 同一遍流式解析顺手收集满足 `fork == false`、`archived == false`、有明确开源 `license.spdx_id` 且高活跃的 `owner/repo` 清单，直接喂给模块二 Repo 线。
5. **输出与登记**：
   - 输出标准 10 列 `manifest.csv`（或 `--register` 直接通过 `store.register_group()` 批量写入 `data_candidate`），按 `(project, 'pr', 'pull/<N>')` 去重，完全复用现行 MySQL 11 表。

#### 3.3 严格的数据新鲜度与合规边界

- **GH Archive 只做“线索发现与规模预筛”，绝不直接拼装为最终交付样本**：
  - 事件流只记录合并瞬间的快照，可能缺少合并后的追评、后续编辑过的正文或准确 `closingIssuesReferences`；
  - 所有进入 `data_candidate` 的 PR，仍由 `collect()` 从 GitHub 原站（极简 GraphQL + 固定 Git 对象）完成**权威核验与完整取件**；
  - 完全符合技术规范书 §4.2“从原始仓库自行采集、非直接交付已发布数据集成品”的合规要求。

---

### 模块四（P0）：合规多 Token / GitHub App 授权池

**新增文件**：`datacollect/github_auth.py`  
**改造文件**：`datacollect/http_client.py`、`scripts/dev_workers.py`

#### 4.1 支持的凭据形态（全部不入 Git、不入日志、不建平台）

1. **单 Token 向后兼容**：继续支持 `DATACOLLECT_GITHUB_TOKEN`（dev 单机零改动）。
2. **多 Token 本地配置文件**：`DATACOLLECT_GITHUB_TOKENS_FILE=/path/to/tokens.json`（权限 `0600`），JSON 数组支持两种条目：
   - 个人/组织 PAT：`{"id": "acct-1", "type": "token", "token": "ghp_..."}`
   - GitHub App Installation：`{"id": "app-1", "type": "github_app", "app_id": "12345", "installation_id": "67890", "private_key_path": "/path/to/app.pem"}`
3. **GitHub App 自动续签**：
   - 用标准 RS256 签发 9 分钟有效期 JWT，调 `POST https://api.github.com/app/installations/{id}/access_tokens` 获取 1 小时有效的 Installation Token，提前 5 分钟自动刷新；
   - 仅依赖轻量化加密库（`PyJWT` + `cryptography`，或复用 `openssl`），不引入重型框架。

#### 4.2 独立限流记账与自动择优切换

- **按令牌隔离状态文件**：
  - 沿用现有 `DATACOLLECT_HTTP_PACE_DIR` 跨进程文件锁机制，将原单一 `api.github.com.graphql.pace` 扩展为按令牌不可逆短指纹隔离的状态文件 `graphql.<sha256(id)[:12]>.json`（存 `remaining`、`reset_at`、`cooldown_until`、`secondary_until`，**绝不写明文令牌**）；
  - 每次发 GraphQL 请求前，扫描全池选出**未在冷却且 `remaining` 最大**的令牌；
  - 请求返回后，用响应头和 `rateLimit { cost remaining resetAt }` 回写该令牌的状态文件；
  - 单令牌遇到 `remaining <= 50`、403/429 或 GraphQL `RATE_LIMITED` / 二次限流时，立即把该令牌置入冷却，**自动无缝切换到池中下一个可用令牌重试**（不直接算作任务失败）；
  - 仅当池中**全部令牌**均处于冷却状态时，取最早恢复时间 `min(cooldown_until)`，若超过 `MAX_WAIT`（60 秒）则抛 `HostDeferred` 让任务回队列等待。
- **监控与统计**：`http_client.stats()` 新增按 `token_id` 维度的 `requests / graphql_cost / switches / throttles` 统计（不含任何密钥明文），便于 24 小时观测核算真实单点成本。

---

## 四、兼容性与不动项清单

| 系统模块 | 是否改动 | 说明 |
| --- | :---: | --- |
| **MySQL 11 表 DDL**（`schema.sql`） | **不改** | 保持 11 张无外键 InnoDB 表，零字段/表结构变更 |
| **交付格式与回读**（`sample.py`、`delivery.py`） | **不改** | 顶层 3 键、12 键有序 `meta`、正文 SHA-256 作 `id`、Qwen2.5 ≥32,000 Token 契约不变 |
| **正文组装与脱敏**（`assembly.py`、`text.py`、`source_filter.py`） | **极微调** | 仅在 `assembly.py` 增补从根构建清单提取 Repo 描述辅助推断 `domain`，其余不动 |
| **判重与机审**（`dedup.py`、`pair_review.py`、`machine_checks.py`、`repository_licenses.py`） | **不改** | 46 桶 5 词直连裁决、同仓异号 PR 豁免、仓级许可台账与第五层 DataTrove 复验全部保持不变 |
| **多平台扩展预留** | **预留接口** | 待甲方确认非 GitHub 的 `meta.source`/`assembly` 格式后，GitLab（MR/Repo）与独立官方文档（Linux man 等）可作为独立来源适配器接入同一 11 表主链 |

---

## 五、分阶段实施与量化验收门禁

每阶段独立提交 Git，必须通过本阶段实测门禁才进入下一阶段：

- [ ] **阶段 A（P0）· PR GraphQL 瘦身 + `commits/files` 下沉本地 Git**
  - **改动**：重构 `github_native.py` 精简 `PULL_FIELDS`、缓存同仓 `REPO`、延迟补查关联 Issue、扩大 `PR_BATCH=10`；在 `git_material.py` 实现 `base..head` 本地提交链与净变更文件还原及单条自动回退机制；联动调整 `store.claim_batch(pr_limit=...)`。
  - **门禁**：
    1. 隔离 MySQL 回归全通过（覆盖多父 merge commit、同路径类型转换 `T`、超过首轮 `first:N` 的长讨论翻页、有/无关联关闭 Issue、本地 Git 无法还原时的单条自动回退、超 250 commits / 3,000 files 拦截）；
    2. **Tokio 同一组 100 个真实 PR 冷启动对照**：100 条组装出的最终 `text` 和 `assembly` 与基线 **100% 逐字节一致**；GraphQL 消耗从基线 **238 点**降至 **≤ 80 点**（降幅 ≥ 65%）；总耗时持平或更低。

- [ ] **阶段 B（P0）· 合规多 Token / GitHub App 授权池**
  - **改动**：新增 `datacollect/github_auth.py`，改造 `datacollect/http_client.py` 按令牌独立记账、自动择优与故障切换。
  - **门禁**：
    1. 隔离单元测试覆盖单 Token 兼容、多 Token 轮换、单令牌 403/429/二次限流无缝切票、全池冷却触发 `HostDeferred`、GitHub App JWT 签名与过期前自动续签、日志与 `.pace` 文件零明文泄露；
    2. 真网双 Token 实测验证跨令牌点数均匀分摊且无并发锁死。

- [ ] **阶段 C（P1）· Repo 线彻底零 GitHub API 化**
  - **改动**：`discover_github.py --line repo` 改走 `git ls-remote HEAD`；`git_material.py` / `github_native.py` 支持 `codeload` tar.gz 流式直拉整仓与体积硬上限；补充构建清单辅助推断 `domain`。
  - **门禁**：
    1. 在现有 10 个真实 Repo 上复验：**GraphQL 请求 = 0、点数 = 0**；拉取的文件清单、正文与 `assembly` 与基线逐项一致；
    2. 补充测试覆盖私有/404/空仓、截断压缩包、超 128 MiB 体积上限保护。

- [ ] **阶段 D（P1）· GH Archive 离线发现与预筛**
  - **改动**：新增 `datacollect/gharchive.py` 与 `scripts/discover_gharchive.py`，支持流式消费 `data.gharchive.org` 小时文件与本地归档目录、离线预筛 + 1% `audit` 抽样、断点续跑和产出 Repo/PR 清单。
  - **门禁**：
    1. 下载连续 24 小时真实 GH Archive 归档离线实测：单机解析速度、产出高价值已合并 PR 数、机器人剔除率、短件预筛跳过率及 0 GraphQL 消耗；
    2. 抽取 100 条 GH Archive 产出的 PR 走阶段 A+B 真实取件，核对合并事实一致率、达长率、漏筛审计结果与单条成品真实 GraphQL 点数。

- [ ] **阶段 E（量产前终验）· 五机自建 MySQL + 已有 OSS 24 小时持续观测**
  - **改动**：部署五台服务器（1 台承载自建 MySQL + 46 桶归并机，其余并行采集/核验/出包）+ 已有 OSS，完成双机只读预检（`scripts/check_prod.py`）。
  - **门禁**：连续运行 24 小时真网观测，分别实测并核算：**① 实际日净入包条数（Repo / PR 分列）；② 每条合格成品实际消耗的 GraphQL 点数、带宽与 CPU 秒；③ 仓级许可与抽检漏放率；④ 断机重领与 SSD 索引恢复正确性**，据此给出最终可承诺的排产与交期结论。

---

## 六、已知风险与边界应对

| 风险 | 表现与影响 | 应对措施 |
| --- | --- | --- |
| **本地 Git 无法唯一还原旧 PR 的 `commits/files`** | 某些历史 PR 的 `baseRefOid` 已被上游清理或存在复杂多路合并，导致 `git rev-list` 数量与 GraphQL `commits.totalCount` 不符 | 不硬凑、不错算；命中不一致时**单条自动回退**到 GraphQL 补查该 PR 的 `commits` 与 `files`，并在统计中记录回退比例（目标 <3%） |
| **GitHub 二次限流（Secondary Rate Limit）** | 多 Token 同 IP 高并发发 GraphQL 或高并发 `git fetch` 可能触发 GitHub 按 IP 的二次限流（403 + `Retry-After`） | 保留合理的单机并发上限与 `Retry-After` 共享冷却；将 5 台服务器分散部署并控制每机并发连接数；优先用 `codeload` 与同仓批量 `git fetch` 压低连接频次 |
| **GH Archive 历史延迟与删仓** | 历史事件中的少数仓库事后可能已删除、转私有或改名 | GH Archive 仅做发现线索，采集阶段遇 404/私有/改名按单条失败留因跳过，不影响同批其他对象 |
| **超大仓库磁盘与内存峰值** | 少数超大 Repo（如 `chromium`、`linux`、`llvm`）展开后可达数 GB | `codeload` 流式解压先按路径规则过滤后再加载文本，超整仓体积硬上限直接 `over_limit` 拦截；本地 Git 裸库按仓加 LRU 磁盘配额定期清理已完成仓库 |
| **仓级许可台账扩展压力** | 扩到数百上千个新仓库时，硬编码 8 仓的 `repository_licenses.py` 会导致新仓批量转复核 | 在阶段 D 放量前同步将 `GRANTS` 外置为独立配置文件，并待甲方确认 5.1 许可清单后扩展标准 SPDX 模板族识别 |

</details>
