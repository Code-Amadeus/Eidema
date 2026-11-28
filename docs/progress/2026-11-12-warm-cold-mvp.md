# 温冷路径 MVP：实际状态与下一道交付线

2026-11-12（Pacific/Auckland）。检查本地 Eidema `2322303b47a24aecfc14769fcc4b0af556cda2c9`，开发 schema11、package 0.1.3；代码尚未作为新运行包部署或接入 Amadeus。
本文是状态核对和交付定义，不是新实验结果。自动采用的 scope 与验收见[规格草案](../design/v1-automatic-adoption.md)。

## 1. 直接结论

**温路径和冷路径还没有可交付的完整 MVP。** 库级温形成、派生与比较生命周期已走通机械闭环；C0 已加入有界有来源冷比较批次、单 Store 滚动24小时默认一次/最多两次控制及 warm/cold 独立任务；P1 已在读取正文前按目标用途组织形成输入，并保存用途绑定和恢复约束。真实提供方、语义精度与覆盖、语义输入选择、自动 Host 投递/调度、持续有用冷产物和实际检索/回答收益仍未验收，前台争用与延迟也无真实证明，不能用合成测试通过代替完整温冷验收。

用户已经要求先把温冷形成初版、取得足够准确性和召回，再考虑生产接入。因此下一道目标是隔离环境内可持续运行和验证的温冷 MVP；并不先把普通聊天开关打开来收集失败。

| 层次 | 已经有的东西 | 不能据此声称 |
|---|---|---|
| 来源与维护基础 | 稳定来源身份/修订、准确引文坐标、已提交增量、固定批次、预算、幂等及重启后的未知尝试处理 | Host 已自动可靠投递全部Session变化，或调度器已经持续跑起来 |
| 候选与检索基础 | 待审候选、支持/变化依据、完整分析读集、失效/清理、原文与待审检索、FTS/向量投影 | 模型已可靠抽取语义，或候选已自动成为正式事实 |
| 显式采纳 | Host确认用户选择的 accept/reject，多来源沿M1更正/遗忘传播 | 后台已获准自动采用，或自动项应该独立于来源删除存活 |
| 派生保留与失效 | dependent/explicit 分开、获准策略发布、支持/读集失效、撤权/遗忘和已知输出传播 | 已有通过语义资格的自动采用配置，或自动项获得独立用户保存凭据 |
| 温形成执行 | 有界执行器、严格完整批次、最多一次 generate、可选策略派生、定向索引与账本恢复；假提供方闭环已通过 | 真实提供方、语义策略、Host 后台投递调度及真实前台争用已验收 |
| 按用途规划形成 | 增量在读取正文前筛选，固定辅助来源共同核验，目标用途绑定随完成/重启保留；原话查找保持独立 | 已选对必要前文、剩余输入足以解释语义，或规划目标本身授予发布权 |
| 固定辅助读集 | 可显式固定跨会话/跨流 context、任务 input_roles、只推进增量、共同范围与权限核验 | 读入 context 已证明同一对象/事件关系，或已自动选对比较输入 |
| 温局部整理 | 有来源比较记录、左右版本片段，以及读取/撤下/更正/失效机械闭环；共用规格、32次旧契约形成诊断、v2离线解析/依赖验证保留 | 模型关系理解、输入选择和实际回答收益已验收，或完整温整理 MVP 已完成 |
| 温备料/推荐 | W1、W1-P、W1-B开发对照，明确预告提供了有用线索 | 换对象时可靠复用、节省真实等待、普通聊天无打扰已经通过 |
| 冷反思 | C0 有界有来源比较批次、单 Store 滚动24小时默认1/最多2、预留/dispatch/unknown 记账、warm/cold 独立任务；合成验证通过 | Host 自动投递/调度、模型关系与输入选择、持续有用冷产物或实际检索/回答收益已验收 |
| 热路径 | P150-F已有冻结的研究基准 | 普通聊天生产自动注入已开放，或温冷已改善真实首字/首音 |

## 2. 已实现的里程碑与证据

| 本地提交 | 交付 | 当时全套合成测试 |
|---|---|---:|
| `28835d1` | 来源逐字引文唯一定位 | 124 |
| `9a90b4c` | 已提交来源、有界任务、预算和恢复 | 172 |
| `488939a` | 待审候选原子提交与统一失效 | 228 |
| `e923110` | 获准原文/待审候选的检索投影 | 295 |
| `2ed5e2b` | 用户显式接受/拒绝、多来源正式生命周期 | 329 |
| `6f28d35` | schema7 派生发布、dependent/explicit 保留与失效生命周期 | 415 |
| `e804b0a` | 有界形成执行器、可选派生、定向索引与恢复机械闭环 | 506 |
| `2f3475c` | schema8 固定 context 读集、输入角色与共同 scope 资格 | 615 |
| `54a07a9` | schema9 有来源比较、左右版本片段与读取/更正/撤下/隐私生命周期 | 703 |
| `b5a7170` | schema10 C0 有界冷比较、单 Store 滚动控制及 warm/cold 独立任务 | 739 |
| `2322303` | schema11 P1 按目标用途规划形成输入、固定绑定与统一有效性复核 | 796 |

796项为最新一次完整套件，不把各行相加。父代理对 `2322303` 对应安装源码独立复跑796项全过，0失败、0错误、0跳过，93.49秒；此前对 `b5a7170` 为739项/87.84秒，对 `54a07a9` 为703项/80.06秒，对 `2f3475c` 为615项/74.21秒，对 `e804b0a` 为506项/70.59秒，均0失败、0跳过。使用合成库、假提供方、合成 selector 和 embedding，不认证真实形成/采用准确率、recall 或200ms前台延迟。旧里程碑的数字只表示当时工程证据，后文 W1/形成实验数字保持原口径。

对应现有接口：[维护](../maintenance-api.md)、[候选与显式采纳](../candidate-api.md)、[派生发布与失效](../derived-api.md)、[有界执行器](../executor-api.md)、[原文与候选检索](../retrieval-api.md)、[有来源比较](../comparison-api.md)、[C0 冷反思](../cold-reflection-api.md)。Maintenance 与执行器仍由 Host 显式驱动，每步最多一次 generate；resume 从已有账本恢复后处理，不再生成。定向检索/索引已接入该有界流程，尚缺实际 Host outbox/对账、后台调度及真实提供方适配；已提交账本不代表未投递消息已经入库。

新增[固定辅助来源设计](../design/v1-formation-context.md)与[context API](../maintenance-api.md#fixed-auxiliary-context)：Host 可显式固定跨会话/跨流的 SourceInput，但产物 scope 只能相同或收窄。任务 input_roles 随固定读集恢复，只有 incremental 推进所属 stream/pipeline 的处理进度；省略参数沿用旧 context，失效时要求重选，不能静默丢弃或偷换新版。来源读取、pending 候选、原文投影及索引共用资格核验，含已登记 Host output 父项的版本、存活和范围；形成与 raw lookup 用途仍独立。这补齐“本次确实看过前文”，不等于已理解同一事件、指代或变化关系。

新增[P1 按用途规划形成](../design/v1-purpose-bound-formation.md)：Host 可以为批次指定 `lookup`、`ordinary` 或两者，增量在读取正文前按来源与已登记父输出的现行用途筛选；固定 context 必须共同合格，不能静默丢弃。省略参数继承已有 stream/pipeline 绑定，显式空值也不能把历史批次放宽。跳过的原话没有被删除或标成已形成，独立获准查找与其他 pipeline 进度保留；后续实际授权/修订事件可重新进入处理。来源/父项在读前或生成中变化会阻止旧结果提交，实际费用与冷额度保留。无合格增量只推进有界元数据，不调用提供方。这是输入规划，不是发布授权；完整实际读集的发布检查未改，也不保证过滤后语境完整。

默认未配置 selector 时候选保留 pending，不会自动发布；这不等于所有候选必须人工确认。后续取得语义资格并获 Host 授权的策略应自动处理可采用报告；未知、冲突或依据不足项留待补证/有界温整理，不能靠全部待审提高精确率。当前合成 selector 只验证机械发布契约，不是已验收或启用的产品语义策略。

新增[局部比较设计](../design/v1-local-comparisons.md)：比较正文复用候选/Memory，左右绑定到准确 source revision/片段，共同必要依据与额外条件沿既有生命周期生效。`reported_change`、`reported_correction`、`coexisting`、`unresolved` 四标签只是报告类型，不自动改原始事实、合并对象或抑制旧检索。比较输入是 provenance；普通更正比较只退役旧比较及已登记输出，原始事实和独立断言保留，新更正 head 不继承旧绑定。discard 只撤下可用 dependent 视图及受影响输出，不是 forget；真正 forget 的完整依据、读集隐私和防重放语义保留。这些机械契约未验收模型关系理解、输入选择或实际回答收益。

本次 P1 工程证据目录为 [`../../../amadeus-public-dev/build/memory-purpose-planning-20261112/`](../../../amadeus-public-dev/build/memory-purpose-planning-20261112/)：[PARENT-REVIEW.json](../../../amadeus-public-dev/build/memory-purpose-planning-20261112/PARENT-REVIEW.json) 汇总冻结清单、提交和边界；[parent-junit.xml](../../../amadeus-public-dev/build/memory-purpose-planning-20261112/parent-junit.xml) 为父代理796项独立完整复跑；[parent-staged-probe.json](../../../amadeus-public-dev/build/memory-purpose-planning-20261112/parent-staged-probe.json) 与 [parent-installed-probe-verification.json](../../../amadeus-public-dev/build/memory-purpose-planning-20261112/parent-installed-probe-verification.json) 核对用途筛选、原话独立可查、父输出限制、绑定恢复、后续授权与生成中撤权，以及安装源码与独立探针一致。合成迁移测试覆盖旧版本、事务失败和两次重启；无真实模型/生产库调用。

此前 C0 工程证据目录为 [`../../../amadeus-public-dev/build/memory-cold-reflection-20261112/`](../../../amadeus-public-dev/build/memory-cold-reflection-20261112/)：[PARENT-REVIEW.json](../../../amadeus-public-dev/build/memory-cold-reflection-20261112/PARENT-REVIEW.json) 汇总提交、22项冻结证据哈希与边界；[parent-junit.xml](../../../amadeus-public-dev/build/memory-cold-reflection-20261112/parent-junit.xml) 为父代理739项独立完整复跑；[parent-staged-probe.json](../../../amadeus-public-dev/build/memory-cold-reflection-20261112/parent-staged-probe.json) 覆盖额度、温冷独立任务、延迟 dispatch、未知恢复及合成产物；[parent-installed-probe-verification.json](../../../amadeus-public-dev/build/memory-cold-reflection-20261112/parent-installed-probe-verification.json) 核对安装的6份运行时哈希与独立探针一致。这是工程证据，不是模型语义或实际收益成绩。

此前比较工程证据目录为 [`../../../amadeus-public-dev/build/memory-local-comparisons-20261112/`](../../../amadeus-public-dev/build/memory-local-comparisons-20261112/)：[parent-junit.xml](../../../amadeus-public-dev/build/memory-local-comparisons-20261112/parent-junit.xml) 为父代理703项独立完整复跑；[parent-comparison-final.json](../../../amadeus-public-dev/build/memory-local-comparisons-20261112/parent-comparison-final.json) 记录最终源码上的合成比较/更正/撤下及隐私边界探针；[PARENT-REVIEW.json](../../../amadeus-public-dev/build/memory-local-comparisons-20261112/PARENT-REVIEW.json) 汇总提交、证据哈希与边界。旧 context/执行器证据作为历史保留，不与最新套件相加。

此前 context 工程证据目录为 [`../../../amadeus-public-dev/build/memory-formation-context-20261112/`](../../../amadeus-public-dev/build/memory-formation-context-20261112/)：[parent-junit.xml](../../../amadeus-public-dev/build/memory-formation-context-20261112/parent-junit.xml) 为独立完整复跑；[parent-context-final.json](../../../amadeus-public-dev/build/memory-formation-context-20261112/parent-context-final.json) 核对联合前文、增量/辅助标记、跨流游标及范围边界；[parent-replan-final.json](../../../amadeus-public-dev/build/memory-formation-context-20261112/parent-replan-final.json) 核对冻结 context、显式重规划和旧费用保留；[PARENT-REVIEW.json](../../../amadeus-public-dev/build/memory-formation-context-20261112/PARENT-REVIEW.json) 汇总提交、证据哈希与边界。这些是假提供方/合成 embedding 的工程验证，不是 semantic 成绩。

此前执行器的历史证据目录为 [`../../../amadeus-public-dev/build/memory-formation-executor-20261112/`](../../../amadeus-public-dev/build/memory-formation-executor-20261112/)。[PARENT-REVIEW.json](../../../amadeus-public-dev/build/memory-formation-executor-20261112/PARENT-REVIEW.json) 记录最终提交、测试、探针哈希及无关改动保留核验；完整复跑见 [parent-junit.xml](../../../amadeus-public-dev/build/memory-formation-executor-20261112/parent-junit.xml) 和 [parent-pytest-final.log](../../../amadeus-public-dev/build/memory-formation-executor-20261112/parent-pytest-final.log)。父代理还针对最终源码哈希运行了三项独立探针：

| 探针 | 证据与覆盖 | 局限 |
|---|---|---|
| `parent_executor_boundary_probe.py` | [parent-boundary-probe-final.json](../../../amadeus-public-dev/build/memory-formation-executor-20261112/parent-boundary-probe-final.json)：reserved 重放只读、跨预算窗口拒发、同 pipeline 换实例拒发、授权形成/派生/索引/恢复 | 合成内存库和假提供方，不证明真实传输取消、跨进程锁或语义质量 |
| `parent_raw_recovery_probe.py` | [parent-raw-recovery-final.json](../../../amadeus-public-dev/build/memory-formation-executor-20261112/parent-raw-recovery-final.json)：完整空批/坏 JSON 后恢复原文索引，不再读来源或 generate，账本不变 | 合成向量只证明路由与恢复，不证明真实 recall |
| `parent_source_shape_probe.py` | [parent-source-revision-final.json](../../../amadeus-public-dev/build/memory-formation-executor-20261112/parent-source-revision-final.json)：合法 int 修订通过，`True`/`1.0` 在 Provider.prepare/调用/游标推进前拒绝 | 只验证来源形状边界，不证明 Host 正文与身份确实对应 |

## 3. 温路径证据到了哪里

| 已完成诊断 | 观察 | 范围限制 |
|---|---|---|
| W1：只看上轮前文备下一轮 | 普通求助1/8、办完后新问题0/8；终稿后再查均7/8 | 该批没有提前说下一任务；不能外推所有自然对话 |
| W1-P：明确预告下一步 | 提前找到目标由10/16升至15/16；普通8/8、办完后新问题7/8 | 新开发材料；未测真实空档、角色回复、首字/首音 |
| W1-P：临时换对象 | 终稿重检15/16找到新依据，但仅1/16同时排除指定旧依据 | “找到新”不等于“材料可直接用” |
| W1-B：逐条对象核对 | 换对象严格留新排旧0/14，未换对象保留正确依据14/14 | 该本地分类器未过硬门控；不是所有对象核对方法都无效 |
| 旧契约形成R/F/D | 32次形成；核心值完整47/64，正式完整结构22/32；空字段归一后结构29/32 | 宽松核心值口径也未达原线；依赖/先行词/条件/时间仍有错误，不能自动发布 |
| v2输出契约 | 纯本地解析与依赖回放已有；64次配对Flash A/B未发送 | 没有新的v2模型成绩，不得把手写正确结构当模型能力 |
| S1零调用表示复放 | 同一D排名改交付完整原话，2/8-doc完整登记源组R50/58→S54/62；ordinary cohort保留64/64登记输入组 | 旧混合读集的派生输出/线索不满足当前ordinary映射；仍有逐项损失，语义/实际回答收益未验收 |

来源：[W1](../experiments/warm-w1-family-holdout-results-20261111.md)、[W1-P](../experiments/warm-w1p-announced-results-20261111.md)、[W1-B](../experiments/warm-w1b-subject-check-results-20261111.md)、[形成首轮](../experiments/formation-representation-results-20261111.md)、[v2离线](../experiments/formation-v2-offline-results-20261111.md)、[暂缓A/B](../experiments/formation-contract-ab-protocol-20261111.md)。

新增[S1结果与限制](../experiments/source-grounded-replay-results-20261112.md)：未新增受测形成/角色回复/embedding/检索搜索/API调用，未打开SQLite；封包先于gold读取。2-doc仍有两项登记源组损失；旧混合读集的派生输出/搜索线索不能直接用于当前ordinary路径，独立获准R原话不因此被否定。S继承含已知译文的旧D分数，不是新的纯Jina跨语言或回答成绩。

温路径有两种不同成果：持久的形成/整理和短时的备料/推荐。前者保留游标积压，后者可以过期丢弃；不能因为某次预取没成功，就否定或停止持久形成基础。也不能因为提前命中15/16，就宣称整个温路径MVP已过线。

## 4. 冷路径已做什么，还缺什么

C0 已实现[有来源冷比较批次](../cold-reflection-api.md)，设计见 [v1-cold-reflection](../design/v1-cold-reflection.md)。Host 选择实际跨时间来源，复用比较记录、必要依据、发布/读取及失效生命周期；一批最多一次 generate，不另建摘要库或费用账本。合成手写输出验证了报告变化、不同对象/条件并存和关系未定的表示，尚未证明模型能可靠理解或选对输入，更未证明持续有用的冷产物。

单个权威 Store 内，滚动24小时默认最多一次、可选且硬限两次的控制已实现，跨用户/角色/流/pipeline/固定预算窗口统一计数；多个 Store 仍需 Host 协调。预留立即占位，仍为 reserved 的尝试不因超过24小时释放；dispatch 记录新的持久时间，终态按 dispatch（未发送则预留）计满24小时，失败/unknown/零实际用量不退款，迟到结算不刷新名额。跨午夜或重启不增加额度。warm/cold 各有独立 active 任务，冷等待不阻塞温进度；恢复/索引与即时更正、撤权、遗忘不占新冷名额。

自动 Host 来源投递与调度、真实 provider/语义资格、输入选择质量、持续有用的冷产物，以及真实检索/回答收益仍缺验证。资源 gate 只是 Host 让路入口，尚无真实前台争用或延迟证明。启动/空闲只是调用机会，不是额外额度；不能把冷反思拆成温任务绕过频率。比较标签不自动改事实或人设；pending 也不是强制逐条人工确认队列。

## 5. 如何才算下一阶段真的交付

| 交付层 | 必须证明 | 当前 |
|---|---|---|
| 库级基础 | 来源→有界任务→候选→检索/显式采纳→更正与遗忘可恢复 | 已有合成工程验证，Host投递未集成 |
| 温形成MVP | 已提交增量自动、有界地形成；合格报告按策略发布，待审不会全部转人工；失败/重启不丢进度；下一次查询能找到有效结果 | 库级机械闭环、派生生命周期与固定辅助读集已做；缺真实 provider/Host 集成、语义资格及实际准确率/recall/延迟验收 |
| 温局部整理MVP | 用当时可见来源处理一个有目标版本的指代/变更关系；未知不硬合并；独立事实不误失效 | 比较记录、左右版本片段、读取/撤下/更正/失效机械闭环已实现；关系理解、输入选择和实际回答收益仍未验收 |
| 温备料MVP | 明确预告时提前找到有用依据，换对象时正确放下旧依据；与终稿后查对照有实际收益 | 有候选方向，复用选择未过线 |
| 冷反思MVP | 一类有用、可追溯且可撤回的系统性产物；低频启动、预算和恢复真实生效 | C0 产物表示、滚动频率/记账恢复及温冷独立任务已有合成验证；持续有用产物、真实 provider/Host 调度、语义质量与实际收益仍未验收 |
| 整体温冷MVP | 前述形成/局部整理及一种冷产物可运行；来源失效贯穿全链；质量覆盖不过度牺牲；前台争用和实际等待满足基准 | 尚未达到，不应进入生产接入 |

温备料是整体设计中的独立增益支线，不强行把“能预测任意下一轮”设为温形成的门槛；如果整体版本暂不提供备料，须公开列为延期，不能把延期写成完成。冷反思也不能被分拆成大量温任务绕过每日限制。

P1 已完成按用途组织形成输入的工程验证；下一步须用真实用途相容的新形成输出检查[S1](../experiments/source-grounded-replay-results-20261112.md)提出的表示收益，不能复用旧混合响应冒充新结果，同时收敛[形成/采用语义资格](../design/v1-automatic-adoption.md)、比较输入选择与关系理解的质量判线及独立验收，并验证实际读取/回答收益；复用已做的比较入口、派生生命周期与执行器，不新增独立审核调用，也不按当前题目关键词修补。冷侧复用 C0 有界批次和已实现的滚动控制，验证持续有用的有来源产物，并补齐真实 Host 调度与前台争用证据。真实提供方集成及模型验证需要新的明确范围和授权；暂缓的 Flash A/B 不发送，保留八家族不动，不接入生产或修改真实记忆数据。

## 6. 后续尝试什么，而不是继续只修当前题目

延续此前原话/抽取/双轨的证据，下表区分已完成的S零调用开发复放与仍待实施的生成/实际使用测试；S已复放，不代表已取得用途相容的新形成或回答收益资格：

| 路径 | 为什么值得保留 | 要回答的问题 |
|---|---|---|
| R：获准原话优先 | 不依赖形成成功；已有实验的强基线 | 没有派生内容时，正确检索和实际回答能做到什么程度 |
| D：原话＋有归属的派生陈述 | 旧形成实验在来源定位层面补回部分缺项；Hindsight的原文/事实分层提供结构参考 | 在相同候选与上下文预算内，能否增加完整依据覆盖，同时不过度引入错主体或丢条件 |
| S：派生搜索线索＋完整原话交付 | 零调用复放2/8-doc完整登记源组R50/58→S54/62、token中位/p95不高于旧D；2-doc仍有两项损失 | 用途相容的新形成能否保留搜索信号，强模型实际使用/回答是否改善；不能把旧混合响应冒充新cohort产物 |
| D＋局部关系视图 | 旧新值同时占用两条窗口已有反例；Hindsight的有来源观察/归纳提供维护思路 | 只有关系有据时组织当前状态和变化线，能否改善实际使用；未知关系能否保持未知 |

Hindsight参考来自[已有钉住代码的核对](../design/v1-formation-output-contract.md#5-和hindsight的关系)；并未在这轮运行Hindsight或验证其最新版本。借鉴的是抽取、归属、原文/陈述/观察分层与来源变更复核，不能把我们的成绩写成复现了该系统。

先固定共享的权限、来源、失效和预算基础，再比较表示与整理策略。各臂使用同一base、相同上下文额度，单独报告额外形成/整理成本；不让某臂偷偷多看来源、未来轮次或更多条目。纯抽取F可用于诊断丢项，当前证据不支持它取代原话成为唯一通道。

开发集只用于发现失败机制；确认按全新事件家族留出，不照搬旧题名、对象词或阈值，也不继续消费已保留八家族。确认期间不调参，失败保留分母。逐层报告“找到→完整进入材料→实际用对”，并同时记录无关时的打扰与必要信息未到的漏用，避免用检索分数冒充回答收益。

每一阶段留档：问题与假设、scope和判线、代码/提示/配置版本、材料及base哈希、可见前文边界、调用预算与实际账目、未完成/失败位置、逐项结果及评审局限。大证据包留本地build，仓库保存小清单和结论；不纳入私人聊天或真实库。达到隔离MVP的质量与生命周期线后再准备外审快照，不以文档数量或测试总数代替交付。
