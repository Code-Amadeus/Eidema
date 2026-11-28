# Eidema：记忆与人格的项目、研究对照

日期：2026-11-06（Pacific/Auckland）。初始横向对照依据为官方文档、项目 README 与论文，没有运行完整候选系统或做同环境成绩对照；同日后续只实测了 Hindsight 的 Recall 剪枝组件，见下节链接。文中的“值得保留”“差距”和优先级是本项目判断，不是论文对 Eidema 的评价。近期 arXiv 论文不因发布日期新而自动成为已验证的生产方案。

后续专题（2026-11-08）：[换对象后，哪些经验能沿用，怎样继续帮用户做决定？](memory-applicability-and-decision-help-2026-11-08.md) 对照了 frame tracking、条件记忆、偏好适用性与澄清策略，另核对了 RP-Reasoner 公开实现的实际调用路径。

## 当前判断与证据边界

Eidema 方向与前沿问题相符，来源、版本、更正和撤回的基础比较扎实；自动形成、长期整理、人格参与选择和自然交互效果仍处于早期。Python、SQLite、向量检索、工具式查找和热温冷分工本身都不是原创算法，也不能据此宣称 SOTA。

以 Eidema `6d22588f1e5c59fa29526d45dafcf99210580f8a` / 0.1.3 与 Amadeus `6b49f9390eb74babc37c47cf1ad65029ebccdf23` 的本地实现为基线。核心 API 见 [M1 契约](../m1-api.md)；Host 的完整验证记录为 `Code-Amadeus/Amadeus: docs/memory_explicit_lookup_results.md`（该提交当时尚未推送，不能将未发布链接视为公开可取的证据）。

已实现的是显式记忆生命周期、多语言语义检索、Host 绑定范围的显式回忆、使用前/交付前复核，以及不含正文的生成答案依赖登记。普通聊天自动注入仍关闭。自然语言保存、更正、遗忘，自动形成，温路径缓存、冷路径整理与人格成长尚未实现。358 项相关 Host 测试、63 项核心测试和 16 次合成真实模型调用是有限接入证据，不能替代领域 benchmark 或上线证明。C1 跨事件混用仍未解决。

记忆使用应分开观察：找到记录 → 检查有效性 → 判断主体/事件适用性 → 决定是否提及 → 按人格表达。当前来源保护主要解决第二步；C1 卡在第三步，普通聊天无关提及涉及第四步。

## 设计与研究的对应

| 设计 | 当前状态 | 研究对应与边界 |
| --- | --- | --- |
| 来源、版本、使用关系与失效传播 | 已实现明确来源及已知派生回复的保守保护 | TRACE 把“仍可使用”独立于“检索相关”研究；本项目尚不等于它的多 agent 返回任务与隐式失效推理 |
| 更正、撤回、遗忘分开，避免只删库记录而保留可入模副本 | 面板/API 和已知来源链已实现 | Bemula 测自然语言遗忘、保留无关信息、再学习和抗提取；Eidema 未运行它，且自然语言遗忘入口尚缺，不能与其分数直接比较 |
| 临时兴趣、推断、建议不自动成为永久事实 | 热温冷设计讨论，尚未实现 | Sleep-time Compute 支持后台预计算方向；Anti-Persistence 揭示持久抽象的错误再生风险，不等于所有总结都不应保存 |
| 人格影响注意与记忆选择，不能改写事实或权限 | 设计方向，尚无本项目效果证据 | PersMem 直接把角色特质接入记忆处理；其结果不能证明我们的模块已具备同等能力 |
| 用户画像与支持/修订它的事件保持关联 | 来源基础可复用；自动画像后置 | PGMem 的 persona 主要指用户画像，不能把其个性化分数当作角色人格保真 |
| 角色知识可见性与数据访问权限分开 | 已记录边界，完整剧情视角策略后置 | ReverieMem 用视角与可见性约束角色知识；过滤外部记忆不能消除模型参数中已知的剧情 |

按整条回复传播依赖可能屏蔽过多后续历史；当前不保证识别任意独立改写，也不收回已发送给模型、显示或说出的内容。可追溯的保护机制是值得保留的工程能力，不是全面解决语义遗忘的宣言。

人物、属性和事件可以是共同事实上的标签、关系与视图。它们可以辅助候选扩展和有效性判断，不必成为固定检索路线。现有来源/使用依赖结构与实体—事件语义图用途不同；后者是否有收益仍需对照。

## 代表项目

| 项目与官方来源 | 本次核对到的能力 | 对 Eidema 的启发与差距 |
| --- | --- | --- |
| [Hindsight](https://github.com/vectorize-io/hindsight#core-concepts) | retain/recall/reflect；并行语义、关键词、图与时间检索；后台 observations；持续更新 mental models/knowledge pages | 自动组织与整理比当前实现完整；可参考证据支持的概括、后台刷新及多通道组合，不照搬全部架构 |
| [Graphiti](https://github.com/getzep/graphiti#what-is-a-context-graph) | 以 episodes 为来源的实体、关系及事实有效窗口；增量更新与混合检索 | 本项目显式生命周期不等于自动时间推理/关系组织。Graphiti 是图构建框架，身份授权和 Host 交付生命周期仍需宿主实现 |
| [Mem0](https://github.com/mem0ai/mem0#new-memory-algorithm-april-2026) | 2026 年算法说明包含 ADD-only 抽取、agent-generated facts、实体关联、多信号和时间检索；SDK/托管生态完整 | README 明确最新成绩来自包含私有优化的托管平台，不能当开源 SDK 可复现成绩。Amadeus 仍须区分角色台词与 Host 执行回执，不能把“agent 说完成”直接映射成执行事实 |
| [Letta Code](https://github.com/letta-ai/letta-code#feature-overview) | 持久身份、记忆修改、MemFS、dreaming、后台 agent、cron/schedule | 对整个 Amadeus Host 的持久运行很有参考价值；不应全部变成 Eidema 存储库的职责。当前 Letta 主仓库已指向 Letta Code，旧 V1 server 在 archive 分支 |

这些项目不是同一种产品：框架、记忆库、托管服务与完整 agent harness 不能用一个宣传分数排名。未对它们的删除竞态、派生答案保护或故障恢复进行同级实测，不断言我们的实现更安全或更快。

## 2026-11-03 的 Hindsight 模型更新

[官方发布](https://hindsight.vectorize.io/blog/2026/11/03/hindsight-models)与 [README 模型表](https://github.com/vectorize-io/hindsight#decision-models)介绍 `hs-decide-1-flash`（0.8B）、`hs-rerank-1`（114M）和 `hs-embed-1`（112M）。decision model 用于相关性、证据充分性、去重与刷新判断；这与“找到候选之后是否采用”直接相关。

官方报告的约 167 ms 是 decision 请求的中位数，相关耗时比较不是我们本机 CPU 的完整链路实测。Recall prune/dedup 默认关闭，prune 仍保留最高排名条目，不能直接视作满足“无关时零注入”。这些模型可以进入后续候选清单，本轮没有下载、试跑或替换当前 Jina。

## Hindsight：优先关注的机制

用户明确提出 Hindsight 值得重点关注。这里优先看可分开验证的机制，不把“整体替换 Eidema”作为默认结论。其基础论文 [Hindsight is 20/20: Building Agent Memory that Retains, Recalls, and Reflects](https://arxiv.org/abs/2512.12818) 将世界事实、agent 经历、概括和信念分开组织；当前官方文档又包含 observations、mental models 与 decision models。论文架构、当前实现和官方性能声明需分别看，不把带出处的概括直接当作没有推断成分的事实。

| 机制与一手来源 | 为什么相关 | 接入前仍要验证 |
| --- | --- | --- |
| [Recall 多通道](https://hindsight.vectorize.io/developer/retrieval) | 图、时间、关键词和语义是并行证据通道，不必按人物/事件标签固定分流 | 本项目已有正确记录排第一的 C1；照搬 RRF 不能证明修好了使用错误 |
| [Observations](https://hindsight.vectorize.io/developer/observations) | 概括关联具体来源、原文引用与支持计数，新事实积压时可回看原始依据 | 有引用不保证概括及事件关联正确；支持依据更正/遗忘后如何失效、在途整理如何复核需独立核对 |
| [Mental models](https://hindsight.vectorize.io/developer/mental-models) | 由预先指定的问题维护答案视图，后台更新、前台直接读取，适合重复需求 | 不能当作能提前回答任意即时问题的缓存；临时兴趣和稳定问题视图应分开，并测试刷新欠账与失效 |
| [Decision model 与 reflect](https://hindsight.vectorize.io/developer/decision-models) | 判断、证据充分性与写作分工，可以成为 C1 候选选择的后续候选 | 本机成本、中日/主体/事件判断、无关时零注入和失败语义尚未测；不能用发布会速度替代我们的链路预算 |

如果 C1 理想选材臂改善，下一步才有依据对照它的判断/筛选组件；如果无损事件语境表示更有效，先研究表示；如果同材料只换回复模型就明显不同，先查模型使用契约。整套系统同时接入会混合这些变量。本轮不安装或运行 Hindsight，也不把文档未说明的行为推断成缺陷。

**后续实测（同日）**：[C1 原生筛选结果](../experiments/c1-hindsight-selector-results.md)单独运行了 v1.2.0 的 Recall prune 与开放 decision 权重，未运行完整 Hindsight。完整中文问题下，关系未知与明确同场的选材正确，明确另场时另放入研究介绍及一般长音练习；Q 的三个情形中两个精确匹配。暖态新增 p95 为本机 GPU 98.3 ms、CPU 1,330.3 ms。可继续研究怎样区分“有助于排除”与“可作为正面依据”，不能据这组样例把相关性判断当事实裁决。

## 论文索引与使用方式

| 论文 | 已核对版本/时间 | 参考价值与不能推出的结论 |
| --- | --- | --- |
| [Hindsight is 20/20: Building Agent Memory that Retains, Recalls, and Reflects](https://arxiv.org/abs/2512.12818) | 首发 2025-12-14；当前能力另核对 2026-11-06 官方文档 | retain/recall/reflect 与证据、经验、概括、信念的组织；论文成绩不直接证明其当前完整产品或本项目收益 |
| [TRACE: Governing Memory Validity in Evolving Multi-Agent Systems](https://arxiv.org/abs/2609.33517) | 2026-09-27，v1 | 相关、真实、来源可查的记录仍可能已不适用；区分显式和隐式失效。其多 agent 结果不直接适用于本地单 Host |
| [Can Agents Forget When Asked? / Bemula](https://arxiv.org/abs/2610.18052) | 2026-10-13，v1 | 看完整遗忘、无关信息保留、再学习和抗提取。论文接入方式依赖系统自有记忆管理，不为所有系统额外代调 delete API，不能拿我们的显式 API 验证直接横比 |
| [More Memory, Worse Agents: Error Reproduction and Anti-Persistence](https://arxiv.org/abs/2610.27406) | 2026-10-19，v1 | 错误抽象可经过执行和再次抽象而再生；临时指导与永久经验可分开。不是禁止全部持久总结 |
| [PersMem: Internalizing Personality into Dual-Pathway Memory for LLM Agents](https://arxiv.org/abs/2609.34372) | 2026-09-28，v1 | 角色特质参与记忆评估、保留、被动与主动检索；可用于以后的人格选择假设，当前不实现人格成长 |
| [PGMem: Tightly Coupled Persona-Memory Graph for Lifelong Personalized Agents](https://arxiv.org/abs/2608.01708) | 首发 2026-08-03；v2 2026-09-02，页面注明 EMNLP 2026 main | 画像信号和支持/修订事件以证据边关联；这里主要是用户画像，不是角色人格 |
| [Staying In Character / ReverieMem](https://arxiv.org/abs/2606.25632) | 2026-06-24，v1 | 第一人称场景、可见性事实、情境相关人格模式；支持知识边界讨论，不代表仅靠检索过滤就能阻止全部剧透 |
| [Why Bother Me Again? / MemPABench](https://arxiv.org/abs/2610.30485) | 2026-10-21，v1 | 同时测偏好选择、实际行为、场景与偏好变化；正确偏好在材料中也未必改变默认互动习惯 |
| [MemoryArena](https://arxiv.org/abs/2602.16313) | 首发 2026-02-18 | 跨会话相互依赖的行动任务，提醒区分问答召回和记忆引导后续行为；当前不运行其环境 |
| [Memora: From Recall to Forgetting](https://arxiv.org/abs/2604.20006) | 2026-04-21 | 记住、推理、推荐与旧信息误用，FAMA 可供指标参考；未采用其成绩作为本项目结果 |
| [MemRL](https://arxiv.org/abs/2601.03192) | v2 2026-02-12 | 语义相近之外用反馈学习记忆效用；效用不等于事实真伪，也不等于临时兴趣权重，本轮不实现 RL |
| [Sleep-time Compute](https://arxiv.org/abs/2504.13171) | 首发 2025-04-17 | 在查询前预计算可能有用的内容；需把后台总成本、过期与撤回一并算入，不能只报前台便宜 |

## 当前优先级

先诊断 C1 的事件适用性，再推进自然使用与保持安静，之后才验证临时关注状态和人格变量。正确记录已排第一的 C1 不能只靠换 embedding 或数据库解释。当前 124 条暖态小库的本地耗时不能外推多年数据量；自动形成前仍需要大库和后台争用验证。

C1 的局部诊断见 [最小对照协议](../experiments/c1-event-mixing-protocol.md) 和 [执行结果](../experiments/c1-event-mixing-results.md)：原材料、语境拆分、理想选材、换回复模型四臂分别有 4/6、5/6、6/6、4/6 明确通过；争议项独立保留，没有一臂达到预注册的严格改善门槛。这次四臂实验未运行 Hindsight；随后开展的 [Hindsight 筛选组件实测](../experiments/c1-hindsight-selector-results.md) 仍未关闭 C1。两轮均不改生产策略，也未运行外部 benchmark。所有原失败记录保留，不能靠反复抽样挑一次好答案关闭问题。
