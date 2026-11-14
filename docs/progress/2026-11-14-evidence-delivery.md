# 完整依据交付与输出追踪：本地实现进度

2026-11-14（Pacific/Auckland）。本轮按[实施范围与验收](../design/v1-complete-evidence-delivery-scope.md)，由 GPT-6.1 Sol xhigh worker 实现，父代理评审并独立验证。基于 `e9db5819c5aba340df07db10aa06e202d30ce501` 的本地工作区，schema12、package0.1.3；未安装、部署或接入 Amadeus，未打开/迁移真实记忆数据库。

## 已补齐的机械闭环

| 接缝 | 当前行为 |
|---|---|
| 完整依据 | `EvidenceDelivery.assemble` 从权威引用读取必要来源的准确版本，交付完整规范记录及短引定位；一组联合依据完整选入或报告省略/不可用。 |
| 预算与呈现 | 按最终 JSON 的字符、UTF-8 字节和调用方本地 token 计数器约束预算；共享记录只交付一次。模型侧只含 s0/g0 别名、Host 归属、正文、定位和记录时间，真实数据库身份留在 Host。 |
| Host 时间 | `format_recorded_time` 使用整数运算呈现 UTC 记录时间，区分已知、未知和超出可呈现范围；不改写原话“今天/周日”，不计算事件日期或创建 Schedule。 |
| 实际读集 | `OutputReadSet` 保存真正交付的原始记录、显式提供的 Memory 引用及已投影历史输出；临时读取但落选的原文不算消费者读集。用于选材但未交付正文的 Memory 不冒充已读。 |
| 输出追踪 | `capture_read_set` 与 `register_output_use` 统一复核和原子登记 Memory、原始来源与历史输出依赖。输出集合封口后不能增加或缩减，重送同集幂等。 |
| 历史与失效 | 原始来源→回复→后续回复→候选/派生记忆的关系纳入既有生命周期。普通变化跟必要依据，隐私清理跟完整读集；独立共用来源与显式记忆不被反向删除。 |
| 旧 API | 纯 Memory 调用继续工作，累计引用不新增数量上限；旧解析接口遇原始来源依赖明确要求统一读集接口，不返回被截掉的依赖集合。 |

公开契约与调用例子见 [Evidence API](../evidence-api.md)。原文及继承原文的历史目前只允许 `lookup`；pending 仅可明确审阅，不自动参与普通聊天。原文许可与派生普通聊天许可保持独立。

schema12 只补充完整输出集合的封口/失效元数据、原始来源快照边、直接历史输出边；Memory 边仍在 `recall_uses`。新关系不存原文、输出正文、译文或正文哈希，不新增权限账本。

## 评审中修正的边界

- **更正前预览**必须包含显式记忆原文的 raw-only 输出及其后继，不能只有提交后的失效正确。半开源片段也覆盖读过整条记录的输出。
- **普通更正、撤权、明确遗忘分开。** 普通更正只退役旧版；撤权清理旧分析并禁止其复活，但可用新的独立依据建立新修订；明确 forget/exclude 才通过现有 `exclusions` 跨无映射修订排除。没有把权限撤销新增为永久遗忘规则。
- **输出依赖容量**在登记时包含即将插入的新输出，避免接受后立即无法复用。既有超过1,000条 Memory 的累计历史保持可登记、可继承。
- **同一 Reader 失败**在本次装配内复用失败，不因另一组引用相同来源而隐式重读；独立合法组仍可交付。

这些修改位于来源策略、输出生命周期和装配边界，没有添加题目关键词、人名/物品特判或独立审核调用。

## 实际验证及局限

父代理在仓库 `src` 上独立完整运行：**872 passed，0 failed，0 error，0 skipped，102.81秒**。运行前后源码与测试文件哈希不变。真实 schema11 夹具对照原基线，迁移/失败回滚只在临时合成库验证；旧 schema1–10 的既有测试也保留。

父代理另用封存 P4 的8个输出验证完整正文、实际读集、预算与原候选不被改写，并跑8组独立检查：混合原子绑定与两层历史、独立显式保存、Reader失败与回调竞态、输出到派生项的传播、写前预览、跨修订排除、撤权后的合法新版本、UTC时间。没有新增评分或生成调用。

盐分计样例可恢复短引裁掉的来信人和仪器；面团样例只交付已声明 r06，不暗补漏引的 r03。错误姓名、错误物件与错误事件日期没有被运行时改写或重新判为通过。**完整交付不是充分依据或正确回答的证明。** P4 原成绩、原门槛和候选待评状态不变。

测试使用合成 Reader、消费者及 token 计数器，没有调用模型、远端 API 或嵌入模型；不代表真实 token 成本、前台200ms、检索质量或回答收益已过线。生产普通聊天、自动采用策略、温冷调度和事件时间归一均未启用。

## 本地可复核材料

完整记录在相邻 Amadeus 工作区的 `build/memory-evidence-delivery-implementation-20261114/`，尚未作为远程附件发布：

- [父审结论](../../../amadeus-public-dev/build/memory-evidence-delivery-implementation-20261114/PARENT-REVIEW.md)
- [独立完整测试日志](../../../amadeus-public-dev/build/memory-evidence-delivery-implementation-20261114/parent-full.log)与[JUnit](../../../amadeus-public-dev/build/memory-evidence-delivery-implementation-20261114/parent-full.xml)
- [独立探针代码](../../../amadeus-public-dev/build/memory-evidence-delivery-implementation-20261114/parent_probe.py)与[最终回执](../../../amadeus-public-dev/build/memory-evidence-delivery-implementation-20261114/parent-probe-r5436q57/results.json)
- [证据清单](../../../amadeus-public-dev/build/memory-evidence-delivery-implementation-20261114/EVIDENCE-INDEX.json)

温冷链路现在增加了可用的依据交付与输出追踪基础；完整语义 MVP 仍需另行验证形成质量、必要来源选择及实际使用效果。本轮没有发送旧 f677 A/B，也没有消费保留确认家族。
