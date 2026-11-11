# 候选显式采纳与拒绝：实现范围与验收
日期：2026-11-12（Pacific/Auckland）
基线：Eidema e92311014b195ef7b28106b9918c628157724e6d，local unreleased schema5。
性质：先冻结语义与验收，worker 实现、父代理评审和独立测试；仅合成库。

## 1. 本轮解决的边界
当前候选提交与检索都已完成，缺的是 Host 确认用户选择后的权威写入边界。
实现有界单项显式接受/拒绝，将用户选定候选保存为已有 M1 显式记忆。
这是“用户现在确认保存此条”的操作，不是自动采用派生事实的策略。
不添加模型、分类器、自动合并、自动替换、常驻规则或热温冷循环。
不得修改 Amadeus 生产策略、安装包/依赖/版本、现有用户数据库。
不得发送暂缓的 Flash A/B，外部请求预算为 0。

## 2. 权威与数据关系
- Host 负责认证 AccessScope，展示当前候选正文、条件、类别与依据，并确认用户选择；传入稳定 operation_id/item_id、候选 ID/expected_version 和 now_ms。
- 库重新读取候选权威行，不接受调用方 DTO 的正文、scope、证据或状态覆盖。
- 接受范围继承候选所属 stream 的 MemoryScope，不允许顺便扩大共享范围。
- 接受不改写正文或条件，不推断人称，不把保存者当作当事人，不更正其他已存记忆。后续改写走既有 M1 correct。
- Host 必须显式选择 M1 支持的 memory kind（fact/preference/instruction/event），无自动 hypothesis→fact 映射；原候选类别保留在内容无关的审查记录中。接受不是事实认证或 system 权限。
- 一个候选只能完成一次接受或拒绝。终态 body/condition 清空，review projection/FTS/vector 清除，原批次含内容指纹清除；候选 ID/证据坐标/形成关联/审查结果仍可追溯。
- 接受生成一条 M1 memory + 既有独立 receipt + M1 search projection/index pending，同事务记录候选审查、版本变化、既有 operation receipt 与 change_seq。不双写正式正文。
- 拒绝不生成 M1 项，不排除来源，不否定同批其他候选，不禁止将来新形成。旧 attempt 重放不能复活该候选。
- 用最少关系承载审查结果与 M1 ID。复用 operation key 命名空间及恢复查询，避免第二套幂等账本。审查关联是 provenance，不是第二份 memory 状态。

## 3. 有效性与重放
- 只接受当前 scope 内、指定版本、仍 pending 的候选。已失效/已审查/错误版本/越权不能新建 memory。
- 采纳事务再次检查当前候选和必要引用的资格；不能借用 Maintenance._current 把已完成 task 或无关新 source 错当过期。
- 普通修订不影响另一独立候选时，该候选仍可接受。privacy 失效的 full task read-set 规则继续作用于待审项。
- 同 operation key 的相同操作返回原 receipt，不重复写、不追加形成费用或游标；同 key 换候选/版本/kind/决策冲突。不同 key 重复接受同一终态也不再保存。
- 遗忘后旧接受 receipt 为 retired，清除内容指纹；旧 key 与旧 candidate ID 均不能复活正文。
- operation_status 与 candidate detail 可供重启后对账；查询仍需 scope 检查，不能因为终态没有正文而泄露其他 scope 的关联 ID。

## 4. 显式保留与更正、遗忘
- 采纳后的条目是用户独立确认保存的显式记忆：原聊天 revision/withdraw/formation revoke 不自动删除它。尚未采用的同批候选照旧失效；自动 derived 采用未来另定，不能用本例外绕过删除来源。
- 采纳保留所有 support 与 transition 坐标，不把联合依据压缩成第一条 source，也不把全任务读集当作联合支持。
- 新 memory 的多来源 provenance 必须可读；旧 Memory.source 单值语义不能虚报。可经 Candidate 关联读取完整 evidence，不要求重写所有 M1 DTO。
- 更正、prepare_mutation、source_retirements 对接受条目的依据必须一致；旧原文不能重新形成已撤回当前断言。多来源坐标接入现有 owning-layer relation，不复制一份条件不一致的来源表。
- forget preview 对全修订家族、全部真实依据与已知输出依赖仍做既有 overlap/confirmation 检查。受影响的其他显式项必须预览并获 confirmed_targets，不能静默删除。跨 scope 隐藏依赖按既有 fail-closed 规则。
- 真正遗忘删除 M1 正文/receipt/FTS/vector，并排除相关支持与 transition、清理待审派生物和对应原文投影；其他无关来源/显式项保留。
- full formation read-set 留作历史暴露记录，不因显式保存就抹掉；独立用户保存不继承所有“同批看过”的材料为必要语义支持。
- managed cleanup 使用既有 single writer、secure-delete、TRUNCATE 和 cleanup_pending。不能承诺删除 Host 副本/已发内容/备份。

## 5. 接口与实现边界
推荐 Candidates.accept / Candidates.reject（具体命名可等价），单项调用、版本必填，返回可序列化、内容无关的 operation receipt。
Candidate 详情可附审查决定、时间和关联 memory ID；不保留第二份已采用正文。
既有 M1 list/recall/revalidate 只在接受后见新条目；候选 review 查询只见仍 pending 项。
旧未完成 index 结果不能复活已审查投影；正式 M1 索引复用现有 pipeline。
schema 若升6须真实迁移1..5；尤其 schema5 现存候选证据、source projections、UUID引用、FTS/vector、任务/预算/M1需保持。不伪造降版本测试。DDL/拷贝失败需原子回滚。
只读测试副本或新建临时库，不开启真实库。

## 6. 验收矩阵（全部必须满足）
1. 全流程：来源→task reservation→候选→review projection→接受→M1 detail/recall→更正→遗忘；含中文与日文、条件、多个联合支持和 transition。
2. 拒绝：正文/条件/投影不可读，同批其他项及原文仍可查；新 task 可提出新候选，旧 submission 不复活。
3. scope/身份：角色/项目/shared 正反对照，错误 user 不可读取/接受/查看旧 receipt；不推断文本“我”的身份。
4. 版本与竞态：来源修订/撤回/排除早于接受会阻断；接受先提交再撤回保留独立 M1；无关修订不挡有效项；同步线程/迟到 embedding。
5. 幂等：同 key、换参数、跨 accept/reject/remember key 冲突；已更正和已忘记后重放；断电式关闭重开对账。
6. 正式生命周期：多来源更正的 retired spans 与 prepare/source_policy 一致；更正家族遗忘完整；overlap 确认、方向性输出依赖、隐藏scope、独立支持保护。
7. 原子性：插入 memory/receipt/operation 或更新候选故障回滚，无半条正式项、半审查或游标变化；不改变预算。
8. 清理：逻辑不可读先于 cleanup；busy checkpoint/restart 恢复；独特合成正文/条件/FTS词项/向量/含内容指纹在最终 managed DB/WAL消失，内容无关 tombstone 保留。
9. 迁移：真实 schema1..5、真实schema5 populated index/候选/预算，foreign_key_check，失败原子回滚，无无关索引或身份丢失。
10. 完整 Eidema 测试通过；旧295项只允许 schema目标断言/必要兼容适配，不放松旧语义。合成 embedder 结果不得称真实模型准确率或200ms验收。

## 7. 交付与隔离
worker 使用 task-local staged 副本开发，不写目标仓库；父代理 review 后有范围/hash保护地安装、独立全套测试、只提交本轮路径。
不得把现存 README、architecture、formation/experiment/progress 等其他 dirty 文档带入提交。
更新本 scope、candidate-api、m1-api、retrieval-api 的相关接口与边界；新增 fixture/test。记录准确命令、通过数、局限。
只本地提交，不推送。用户后续单独决定部署和模型验证。

## 8. 实现前评审裁定
- 接受/拒绝应有明确终态，不用 `invalidated` 加特殊原因冒充审查结果；来源失效仍保留原语义。
- 正式来源复用既有 origins 的关联与一份展开关系，接受候选仅关联 candidate_evidence，不复制证据坐标。
- 同意维护模块 `_lookup_eligibility` 使用该共用来源关系：否则多来源更正后旧原文可能重新物化。这是必要的 owning-layer 补点，不改变触发策略。
- 接受/reject 的 operation_status 即使在遗忘后，也要通过候选所属 stream 检查访问范围。

## 9. 实现与合成验证结果
- 实现 `Candidates.accept/reject`，必填当前版本和 Host 明选 memory_kind；正式状态为 accepted/rejected，来源失效仍为 invalidated。复用 operations 命名空间与恢复查询，无第二套幂等库。
- origins 的直接坐标或 candidate_id 二选一；一份 memory_sources 展开关系覆盖 correct、prepare_mutation、source_retirements、forget 与原文 lookup 资格。Memory.source_candidate_id 提供可发现的依据关联；候选多依据不虚报为单一 Memory.source。
- 所有终态清除候选正文/条件/检索投影与形成批次含内容指纹。接受操作指纹仅含 decision、candidate ID、version、memory_kind，遗忘后保留该无内容参数摘要以拒绝换参重放；普通 M1 内容指纹仍清除。即使 retired receipt 仍校验候选 stream scope。
- schema6 真实迁移1..5；只在初始化迁移窗口受控关闭 FK 并启用 legacy rename，候选 authority CHECK 重建保留现有 evidence/retrieval UUID/FTS/vector，提交前检查FK，异常原子回滚并恢复设置。
- 旧295项保持；新增34项覆盖中日文条件、多依据/transition、拒绝/新形成、scope、幂等/重启、同步撤回竞态、迟到向量、事务故障、方向输出依赖、overlap/隐藏scope和数据库/WAL清理，以及schema5保真/故障迁移。完整套件329通过；准确命令和日志见本任务 DELIVERY.md、pytest-final.log。
- 旧测试适配仅schema6目标、增加的nullable元数据列、真实schema1构造和候选迁移故障注入位置；不放宽旧生命周期断言。
- 此显式保存是受控出口，不规定未来每条自动形成都必须人工确认。未来获准自动采用必须继续采用 derived 依赖失效，不能调用本独立显式凭据路径绕过撤回。
- worker交付阶段仅使用任务内合成SQLite数据库、现有Python运行时和本地测试；外部调用0，未改目标仓库、生产策略、安装包/依赖/版本或真实记忆库。父代理后续评审安装另行记录。结果不认证真实模型质量、200ms延迟，亦不承诺删除Host已发副本或备份。
