# 初版施工4：原话与待审派生内容的索引、检索和复核

2026-11-11（Pacific/Auckland）。基线Eidema `488939aabc1e15f21a031cf7e28ab5d1f95d2058`，本地schema4，228项测试。用户要求继续下一项。实现交6.1 Sol xhigh worker，主代理负责scope、评审及独立测试。Flash A/B继续暂停；不接Amadeus、不操作真实记忆库、不安装包/模型、不新增外部请求、不推送。

## 1. 交付与消费边界

建立可重建的检索投影：Host明确允许查找的原始记录，以及专门供审查的待审候选。全文和语义通道均实现，使用现有Host注入的Embedder接口，不绑定或下载模型。已有M1显式记忆的存储、召回排名和生产开关保持原行为。

- **原话查找**只返回当前获准的原始记录，标明是原话及其规范来源，不把原文断言当现实真相。
- **待审候选检索**是显式选择的审查入口，结果持续标记pending，不进入默认原话查找或M1普通召回。
- 没有已采用的自动派生记忆；本轮不新增采用/审核模型/自然语言工具协议/普通聊天注入。不能把“可检索”升级成“已采用”。
- 人物/事件等内容标签仍是辅助视图，这里的区分只依据权限与采用状态。

可用两个明确入口，内部复用一条检索实现。具体名称由worker收敛；不得用默认开启include_pending的混合事实入口。scope是访问归属，不是说话者或当事人；结果不得自行把“我”改成scope.user_id，Host以后按规范来源恢复作者/剧情语境。

## 2. 来源查找许可与物化

当前formation_allowed不代表原话可查。给SourceChange/source_states/source_changes增加 **lookup_allowed，默认False**；置于现有构造参数之后，旧调用继续有效且不自动开放原话。新字段是Host用途许可，模型不得决定它。schema迁移中历史行均默认False，不推导旧授权。

许可、原文revision、Host记录时间或policy_revision变化，都参与source state_version与feed幂等检查。lookup单独撤销不等于撤销formation；已形成候选在其形成权限仍有效时可保留用于审查。普通source revision、withdraw、形成权限/策略变更及既有排除仍按原合同处理。旧在途形成任务继续采用整个固定状态版本复核，不偷偷忽略元数据变化。

Host先取得当前whole-record SourceInput式的版本引用，再提供该revision的规范原文进行投影。可以新增窄的当前来源引用读取入口；复用SourceInput，不另造一套身份。来源必须属于已绑定stream并通过AccessScope、lookup_allowed、upsert当前版与M1排除/退休复核。

- 原文由Host提交，库不读取Session/文件/网络。引用固定source state_version；词法准备可在事务外，提交前再验证，防止准备期间撤权。
- 同当前引用与相同原文重送幂等；同一固定版本却换正文明确冲突，不静默归一换行/标点或更新原文。重送不能刷新版本或新建重复投影。
- 不再把源正文指纹留作不可清理墓碑；现存受权投影可直接比较正文。撤回后仅留来源控制元数据。
- 原文投影是可删除缓存，不是Host原始记录或独立保存凭据。先撤lookup再重授、同批撤回再upsert，也必须删除旧投影；后续须由Host按新引用重新提供文本。旧引用/旧索引结果不能复活它。
- 原文范围先为whole-record；任一排除/同版退休片段使整条原文投影不可读。不猜未变片段或做摘要绕过；精细的允许片段投影另有scope。
- 保存完整有界原文，不按向量分片截断原文。明确输入大小上限并拒绝超限；不把长记录静默切掉后伪称完整。

## 3. 检索投影与候选待办

建议一个新的小型检索facade，借用MemoryStore唯一连接、锁、索引锁和embedding gate；不新建服务、数据库或模型实例。索引表可统一表示source与candidate两种投影，记录规范目标引用、不可复用的document ID、目标版本、scope所依赖的stream及原文/候选正文、词法投影、向量状态。FTS5使用external-content与secure-delete，向量仍为同库BLOB。

来源/候选才是权威，投影可重建。document ID删除后不能复用；选择AUTOINCREMENT或等价稳定方案，不能让旧引用与新建行碰撞。返回引用需绑定投影ID、目标种类和版本，不能把调用者DTO中的正文视为数据库事实。

公开引用还须能区分不同数据库中碰巧相同的行号/版本：使用独立UUID document_key，整数document_id只作内部FTS/向量关联。不能把另一库的同号行当作原引用目标。

候选物化只读取当前pending Candidate的权威正文/condition及row_version，不接受调用者替换的候选文本。只在显式审查用途调用时建立其投影。原有Candidates.pending_index应在已物化后不再重复返回同一待办；Candidate.index_state可扩展为ready表示“投影已建立”，而投影自己的embedding状态表示“语义通道是否ready”。这两个状态分工必须说明，不能让“投影ready”冒充语义ready或采用完成。

确需扩展schema4候选CHECK时，事务性迁移真实候选/evidence关系，保留pending/invalidated、旧正文/条件、指纹、行版本、任务及预算。不得为避免迁移而留下状态含义相互矛盾的兼容分支。最小表和命名由worker依据现有约束提出；不建通用图谱、任务DSL或另一份用途真源。

## 4. 全文与语义通道

- 可复用_terms的确定性词法处理、normalized与Embedder.prepare_query/split_passage契约；不复制模型adapter或加入翻译/重排/语义审核调用。
- FTS词法只作一个候选通道。新独立入口以语义排序优先、词法补充；不让大量弱双字匹配把强语义候选挤掉。不扫描阈值、不改现有M1默认hybrid/semantic_first行为。
- 没有模型/未索引/失败/忙时保留可用FTS并明确coverage状态；纯FTS是退化而不是语义通过。不编造一个未经校准的“可以自动用”的分数线。
- 当前scope/用途没有可评分向量，或调用者显式给零向量扫描预算时，不调用query embedding；仍准确报告FTS、未就绪或预算省略。每路候选池上限与并集结果上限分别计数，不把重叠遗漏重复解释成独立丢失。
- 精确向量检索复用现有分批numpy矩阵计算思路，按文档最佳chunk分数聚合，稳定排序。不能增加逐行Python dot的新慢路径，也不在本轮引入ANN服务或永久向量缓存。
- 计算预算用显式有界max_vectors、候选池和结果/字符上限；截限须报告partial/scan_limited/budget_omitted。不要靠默认短超时悄悄舍弃候选来声称达标。embedding资源等待可有限并报告busy，复用当前共享gate和查询优先规则，不占数据库写锁等模型。
- 查询优先保留当前query，再交prepare_query按模型预算加历史；不做模型式指代改写。测试带历史与跨语言通道，但合成Embedder结果不算Jina实测质量。
- 返回完整有界原记录/候选及明确来源；上下文额度不够则省略并计数，不裁成无标识的半句话。可按版本引用单独查看全文。自动选材/回答与主模型prompt装配后置。
- 最后返回与显式revalidate时从当前库取正文，按scope、种类、投影ID、版本、来源/候选状态复核；旧结果与被篡改DTO不能绕过更正或遗忘。不能按全局change_seq变化就丢掉所有仍有效结果。

## 5. 有界索引、模型版本和争用

索引批次需限定文档数与chunk数；准备/分片/embedding在DB事务外，提交时复核投影仍存在、目标版本/资格有效、embedder仍是原实例和配置版本。分片非空且拼接等于原文；维度、有限值、非零向量及返回数量验证。失败只存固定错误码，不存异常正文，不静默重试。

复用MemoryStore._index_lock与_embedding_lock，M1和新投影共享同一个Host模型实例及公平调度；逐chunk让出资源，不能再建一把隔离锁把GPU/CPU并发放大。初始化/configure_embedder变化同时使新投影旧向量失效并进入待重建；不混用不同版本或维度。FTS可继续读取。语义结果不得在query嵌入后模型已改变时被标为ready。

这里的重建针对实际配置version/dimensions变化。None只表示资源暂不可用，不能清掉持久向量；同version/dimensions的新实例可以复用已完成索引。旧在途调用仍须按实例身份判迟到；这与已完成缓存是否可复用是两回事。

投影枚举/coverage区分：有权限但尚未物化、已物化但向量未就绪、失败、忙、实际没有结果、预算省略。可以只对已物化语料报告精确索引覆盖，未物化数量/原因要如实标注，不能声称搜索全部Host历史。尚未形成候选不应阻断已获准原话查找。

## 6. 同事务失效与清理

SourceChange修订、时间/策略/许可变化或withdraw在原事务内移除旧原文投影/FTS/向量；lookup-only撤销不清掉仍获准的待审候选。M1 correct产生的同版退休和所有来源排除同事务移除包含相关片段的whole-record原文投影。

候选普通/隐私失效继续原规则，同时同事务删除对应检索投影与全部向量。可用必要的SQLite触发器或窄拥有者hook减少重复规则；必须覆盖Maintenance.append_changes、M1.correct/forget、Candidates.exclude_sources及candidate失效全部入口。作用域和来源键反查应有索引，不能每次扫描全部任务/待审项。

晚到的嵌入、旧查询结果、缓存引用、旧来源投递均不得使已删内容回归。另一未受影响来源和独立M1显式记忆保留。lookup授权重授只允许新状态重建，不自动恢复旧向量。

源正文、词法投影、候选投影、向量BLOB都属于清理契约；复用cleanup_pending、secure_delete、两张FTS表的受控optimize与同连接TRUNCATE。busy可见、重开恢复。检查临时文件中唯一合成正文/词项/向量字节在清理完成后消失；不宣称能清Host备份或已经返回的对象。

## 7. 文件与实施边界

预期worker拥有：新src/eidema/retrieval.py或同等单一facade及其必要小类型；maintenance.py增加lookup许可及引用接缝；store.py最小schema5/embedding配置/cleanup/来源退休接缝；schema.sql；candidates.py最小投影状态/失效接缝；__init__.py；新tests/test_retrieval.py及真实schema4 fixture；旧tests仅必要schema断言/新增默认字段适配；新docs/retrieval-api.md与现有API的版本/职责更新。

你不是唯一在代码库工作的人，不撤销其他修改，不纳入既有脏设计文档。先在本任务staged中实施，提供before/after哈希、完整diff与守卫installer；父代理评审安装后独立测试并只做本轮本地提交。不得推送、构建wheel、pip install、改依赖版本、加载/下载真实模型、运行暂停实验或读真实DB/聊天。

可使用确定性合成Embedder验证词义映射、中文query与无词法重合日文的语义通道；这不是模型准确率、性能benchmark或生产策略实验。所有数据库在task/tmp或pytest tmp_path新建。不得用未消费确认家族。

## 8. 验收线

1. 旧SourceChange调用/真实schema1..4升级默认lookup禁用；formation-only不泄漏原话，lookup-only不自动形成候选。身份/scope/当前状态/同版正文冲突与幂等正确。
2. 未形成任何候选时，已授权原话可FTS与语义查找。待审候选仅审查入口可见，两个新入口与M1结果互不冒充；scope不当成主体。
3. 中文查日文无词法命中、同义改写、带历史prepare、强语义与弱词法对照通过合成通道测试；不宣称实测模型表现。空查询/无结果/未知模型/失败/busy明确。
4. 分片完整性、错维度/NaN/零向量/错误数量、批次和字符/向量上限严格验证；无静默丢失或自动重试。超限/未索引coverage可观察。
5. M1与新投影资源共用、查询与索引公平；模型在锁外运行；模型版本切换/索引期间withdraw或forget/候选失效使晚结果不可提交，不产生部分向量。
6. lookup许可的撤销/再授及同批ABA使旧发布token、旧索引和旧结果失效；新状态可由Host重新提供原文，旧rowid不复用。source普通修订也不重用旧码点/正文。
7. M1退休精确到revision但whole原文投影停用；独立候选仍按其证据保留。真正遗忘清读集派生和原文投影，M1独立保存语义不变。
8. 所有失效入口的正文/FTS/向量在同事务不可读；故障回滚、busy清理与重启、唯一合成内容/词项/向量的物理清理；旧引用revalidate及被篡改DTO不能返回旧内容。
9. 候选待办只物化当前权威版本，ready只表示投影存在；模型未就绪时不能谎称语义ready，配置变化能重建而不丢采用/候选状态。长记录不被静默截断。
10. 真实历史schema升级保全M1、源账本、任务/预算、pending/invalidated候选/依据/指纹。迁移失败完全回滚。全套228既有测试（仅必要版本/新增默认字段调整）及新增验收全部通过。

本项不测普通聊天、真实模型质量或200ms端到端体验，不以索引测试冒充热温冷完整可交付。

## 9. 本轮实施结果

本地schema5与独立Retrieval API已完成：原话与待审审查入口分开，FTS5与同库向量可用，权限/版本/索引状态及所有失效入口闭合。worker全套295项通过，主代理在开发工作区独立复跑295项通过（原有228项、新增67项，0失败、0跳过）。

评审修正了公开引用跨库同号碰撞、无模型/同配置预热误删向量、空语料无用查询嵌入三个实际问题。覆盖真实schema1..4升级及回滚、独立许可默认关闭、并发晚结果、共享资源、查询退化、原文/候选/FTS词项/向量的同事务失效与文件清理。所有模型通道测试使用确定性合成Embedder，不包含真实Jina/Flash质量或端到端时延成绩。

详见[检索API](../retrieval-api.md)。仍没有候选采用、模型客户端、真实Session接入、普通聊天自动注入或后台调度。Flash A/B继续暂停，未安装包、未操作真实记忆库、未推送本轮代码。
