# 换对象后，哪些经验能沿用，怎样继续帮用户做决定？

2026-11-08（新西兰时间）。本次是针对[连续对话历史片段实验](../experiments/object-switch-history-ablation-results.md)的定向调研。查阅论文、作者发布的代码和产品文档；只对一组公开模板做了离线字符串检查，没有运行候选模型、发起新一轮对话评测或改变生产策略。

**建议复用三件已有的东西：对话中的对象与任务范围、按用途而非按相似度判断记忆、用下一轮结果衡量澄清。** 我没有找到一个经过公开验证、能直接接入现有本地日语角色、同时处理换人/换物、恢复原对象、给出有用建议，并有 ≤200 ms 新增实质首字实测的组件。可直接拿来的是已有的对照方法、提示范例和评测代码；哪些适合我们的角色，仍需验证。

## 先确定问题落在哪一层

在我们的 8 个事件、16 个配对位置上，两侧当轮都没有长期笔记。只遮去此前角色回复里的旧规则后，旧笔记具体打扰从 6/16 到 0/16，确切错套从 4/16 到 0/16；决策帮助仍为 2/16。原来两个有用回答都没保住，新出现的两例又来自同一事件。给纱季买扇子时，角色可以不说旧规格，却仍然主张先让千夏满意。[原始对照与逐对回答](../experiments/object-switch-history-ablation-results.md)

这里有三个不同的问题：**当前在替谁、为哪一件事作决定；旧记录对这个决定能证明什么；即使它证明不了答案，角色下一句话还能帮什么忙。** 再精确的检索器也无法从关于千夏的正确记录里恢复一条从未给出的纱季偏好。

外部有两种相互补充的观察。[Beyond Continuity（2026 年 5 月预印本）](https://arxiv.org/abs/2605.09268)分别测用户是在延续还是转向、此时该选哪些历史，发现两项都可能失败；它主要测转话题，不能等同于同一话题换受益人。[The Right Source Is Not Enough（2026 年 11 月 3 日预印本）](https://arxiv.org/abs/2611.05124)在两种语音模型上发现，开放问答里封住无关历史源的直接访问会消除多数历史值错误，而在选择题中，已有的间接影响仍可留下。它与我们“找对来源也不保证用对”的观察相容，但干预的是语音模型内部计算，并非对我们的文本角色或历史删词法的复现。

## 已有方法：能借什么，不能替我们做什么

| 方法与证据 | 可复用部分 | 与 Eidema 的距离 |
|---|---|---|
| [Frames](https://aclanthology.org/W17-5526/) 有 1,369 段真人旅行预订对话，允许比较和重访不同方案；[frame tracking 模型](https://aclanthology.org/W17-2626/)把当轮的具体约束对应到被引用的方案。Microsoft [SMCalFlow 的论文](https://arxiv.org/abs/2009.11423)与[代码](https://github.com/microsoft/task_oriented_dialogue_as_dataflow_synthesis/tree/bbd16fe69687b1052a7b5937ee7d20b641f2e642)还区分引用旧内容和修订旧请求。 | **同一主题可以同时有两套有效约束。** 新对象不覆盖旧对象；用户回到旧对象时可以重新引用，无需删除聊天历史。 | 旅行、日历等有预定义的结构。Frames 本身也允许方案间继承；“换受益人时不默认继承私人偏好的值”是我们根据本地错误作的选择，并非论文的通用规则。无需把自然聊天改成填表，也不必新建事件图或给每个人固定检索路线。 |
| [Rasa CALM 的 flow](https://rasa.com/docs/reference/primitives/flows/)默认在流程结束时重置该流程中收集或设置的槽位，显式声明的值才跨流程持久保留。[Hindsight Recall](https://hindsight.vectorize.io/developer/api/recall)支持按调用方提供的标签过滤；非空严格匹配可排除无标签项。 | 有明确参与人和目标的 Host 工作流，可以借用**局部状态的生命周期**。已知受益人时，可直接限制适用范围。 | “流程已结束”和“同一个聊天任务中换了人”不同。由谁识别切换仍是问题；对候选做过滤也触不到已经说进历史的角色台词。Rasa 是行业设计参照。Hindsight 的标签可作辅助视图，不用作预设的话题分类。 |
| [Evolving Conditional Memory（COLING 2025）](https://aclanthology.org/2025.coling-main.254.pdf)把有效条件和记忆内容一起表示；[Google 的 Sufficient Context](https://research.google/pubs/sufficient-context-a-new-lens-on-retrieval-augmented-generation-systems/)区分“材料有帮助”和“材料足以回答”。 | 可以沿用旧经验提醒的**选择维度**，而不把旧人的**取值**交给新人。保留来源与适用条件有用。 | 前者包含检索/自反思设计，后者多是知识问答；都没证明开放式日常决策应当一律拒答、追问或追加一次审核。我们已有 condition 和来源，不需要先改 schema。 |
| [RPEval / RP-Reasoner](https://arxiv.org/html/2601.16621v1)把偏好分为忽略、辅助、主导；先前偏好和当前发言分别作为判断线索。作者在商业助手收集的**已有失败样例**上报告改善（表 4），不是全流量解决率。 | [公开数据、标签和脚本](https://github.com/XueyangFeng/RPEval/tree/0f8bce80a03e6b86426485264b14ae7de49cc8f9)可直接作离线基线。仓库另有一个[单次回复提示范例](https://github.com/XueyangFeng/RPEval/blob/0f8bce80a03e6b86426485264b14ae7de49cc8f9/prompts/prompts.py#L15-L48)，可借其判断方式。 | 三档表示本轮用途，不应变成永久记忆权重。完整研究方法与公开评测入口有实质差异，见下；单次提示也不是已验证的日语语音方案，不把它的分析或 JSON 读给用户。 |
| [Rao & Daumé（ACL 2018）](https://aclanthology.org/P18-1255/)用澄清后获得的信息有多大用处来排列问题；[Zhang 等（ICLR 2025）](https://proceedings.iclr.cc/paper_files/paper/2025/hash/97e2df4bb8b2f1913657344a693166a2-Abstract-Conference.html)根据后续可能的用户回复与最终回答来评价“直接答还是问”，并公开了[推理/评分代码及数据](https://github.com/mikejqzhang/clarifying_questions/tree/cfda2bdf3946de19a7ab4e7a8bc764ee8526ef95)。[Amazon 语音助手研究](https://www.amazon.science/publications/deciding-whether-to-ask-clarifying-questions-in-large-scale-spoken-language-understanding)也用候选解释和上下文来避免遇到一点歧义就追问。 | **只问答案会改变选择的问题。** 尤其值得直接复用的是评法：给出用户可能的回答，再看角色是否据此帮到了用户，同时计入不必要的追问。 | 技术支持问答、歧义事实问答、语音意图解析与开放式角色聊天有差别。离线模拟下一轮无需进入产品热路径；回答的语气、体感延迟、用户会不会被打扰仍要本地测。 |

**两个暂不直接接入的候选。** Hindsight 的[已测版本的决策重排接口](https://github.com/vectorize-io/hindsight/blob/34a138684a899b6ec34175f7a2b633860466d289/hindsight-api-slim/hindsight_api/engine/decision_rerank_interface.py)判断给回答者看一份材料有没有帮助。我们的 [C1 本机实测](../experiments/c1-hindsight-selector-results.md)中，从已有候选开始筛选的暖态增量 p95 是 GPU 98.3 ms、CPU 1,330.3 ms；六次回答的结果并没有胜过对照。这不是普通语音首字耗时。另一项很接近的问题是 2026-11-03 的预印本 [BACE](https://arxiv.org/html/2611.05517v1)：它在封闭的购物指代任务中选择问还是答。[作者实现](https://github.com/csu-signal/Clarifying_Ambiguous_References/tree/2c37d4a7dc73141804d03720be9f261453af9915)依赖候选物体及属性、冻结的生成模型写出问和答两种候选，再由读取隐藏状态的评判器选择。可以借“多问一句值不值”的比较，但不能把一个小评判头等同于完整系统免费，也不能拿它直接决定不熟悉的相框该放哪一档。

## 一个会影响是否直接采用的源码细节

核对 RPEval 的作者仓库 `0f8bce80`。[单偏好入口](https://github.com/XueyangFeng/RPEval/blob/0f8bce80a03e6b86426485264b14ae7de49cc8f9/generation_task/eval_single.py#L83-L112)依次调用三个排序提示，再[生成一次回复](https://github.com/XueyangFeng/RPEval/blob/0f8bce80a03e6b86426485264b14ae7de49cc8f9/generation_task/eval_single.py#L166-L187)；[多偏好入口](https://github.com/XueyangFeng/RPEval/blob/0f8bce80a03e6b86426485264b14ae7de49cc8f9/generation_task/eval_multi.py#L189-L230)则是两次排序再回复。分别为 **4 次、3 次生成**，未计离线裁判与异常重试。另一个 `policy_cot` 分支一次完成，但没有证据说明它具有完整 RP-Reasoner 报告的效果。

更关键的是，该提交[导出的排序模板](https://github.com/XueyangFeng/RPEval/blob/0f8bce80a03e6b86426485264b14ae7de49cc8f9/prompts_715.py#L89-L113)在单偏好情况下是同一个模板，两个多偏好排序也是同一个模板。[最终回复模板](https://github.com/XueyangFeng/RPEval/blob/0f8bce80a03e6b86426485264b14ae7de49cc8f9/prompts_715.py#L47-L65)的占位符只有偏好与问题。我们核对了源文件的 Git blob，用同一合成问题只把所选策略从 IGNORE 换成 DOMINATE，按导出字符串渲染，两种最终提示逐字相同。这是**这个公开版本的静态复核**，没跑作者的模型或部署环境，不据此否定论文。可直接借用数据、三档概念、单次提示作对照；原样运行该多步入口不能作为已复现论文算法的证据。数据与代码许可证分别列在[作者 LICENSE](https://github.com/XueyangFeng/RPEval/blob/0f8bce80a03e6b86426485264b14ae7de49cc8f9/LICENSE)。

## 现成评测能省掉哪些工作

- [BenchPreS（EMNLP 2026）](https://aclanthology.org/2026.emnlp-main.1040/)专门把不恰当使用率 MR 与恰当使用率 AAR 成对报告；其场景是带有社会规范的对外沟通，不是替另一人选东西。它说明为什么不能以“更少提及旧偏好”单独判胜。与之相邻，[OP-Bench 会议定稿](https://aclanthology.org/2026.emnlp-main.1168/)发现记忆使用后的处理改善有限、还可能削弱有用的个性化。
- [MT-InfoSeek](https://arxiv.org/abs/2608.14808)及[作者评测工具](https://github.com/mims-harvard/MT-InfoSeek)区分“问了什么、何时问、所得信息能否确定答案”。这可帮助识别一句“你喜欢什么？”是否真的排除了某个选择。其任务通常存在唯一答案；买团扇或挑唱片未必如此。在我们的场景中，有依据的条件建议或可逆试验也能算成功，不需要强行追问到唯一答案。

## 对 Amadeus 的取舍

以“明天改给悠人挑开场唱片”为例。真央在**她那次聚会**要求每面 ≤18 分钟。能带到新问题里的，是“开场要留多少交谈时间会改变选盘”；不能默认带过去的是“悠人也要 ≤18 分钟”。若悠人已说想多聊天，角色可直接建议先播较短的一面；若眼前候选的选择确实取决于开场安排，可以问：“悠人想先让大家聊起来，还是坐下完整听完一面？”若用户说“就按真央上次的条件选”，这才是当轮新授予的适用依据。若用户只是在分享晚会的感受，则没必要将聊天变成选盘问卷。这是基于上述工作给 Eidema 的推论，不是某个现成库的保证。

**我的优先级：先复用回复策略和评分法，不接入新内核。** 保留现有 SQLite、语义召回和显式回忆。先让**已有的角色回复调用**以当前受益人/物件和本次目标为准，选择直接回答、给可核验的条件式建议，或问一项会改变选择的信息；不新建强制每轮运行的分类器，不自动删先前台词，不要求把一个新状态对象持久化。Host 仍在入模前处理权限、遗忘与范围；角色答得克制不能替代那些边界。零次额外模型往返也不等于零新增毫秒，提示长度和回复开场都要计入实质首字 p50/p95。

若之后做一个验证，我会先对照现有回复与上述单次回复方法，配上“仍是原对象”“换对象”“明确要求沿用旧条件”和“只是分享”四类。复用已公布的三档标注和后续轮结果评法，加一项我们已有证据证明不可缺的判断：**最终建议实际在替谁服务**，不只查有没有复述原值。旧 16 轮保留作回归，另用新事件作验证。完整多调用方法至多当离线参照；相同条件下如果决策帮助、原有正确使用和 200 ms 的体感目标不能同时保住，普通聊天自动注入继续关闭。本次没有设计或运行新 benchmark。
