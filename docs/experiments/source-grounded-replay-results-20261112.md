# S1：派生线索搜索、完整原话交付的零调用复放

2026-11-12（Pacific/Auckland）。**在所述映射下，旧混合读集产生的派生输出/搜索线索不能直接进入当前普通聊天路径；独立获准的R原话不因此失去资格。** 本轮是已暴露开发材料上的表示诊断，不是采用资格或生产策略。沿用库代码 `b5a7170`、schema10、739项工程测试；本次不改产品、不部署，也不把实验单元测试加进739的历史口径。S是本轮定义的反事实，不是对Hindsight实际实现的断言。

## 范围与用途边界

只复用16个开发家族、96条合成来源和32份既有Flash形成结果（22 complete、4 partial、6 failed，116正式接受项）；不修复输出、不采用148项事后诊断。96个已运行查询的R/D各192包逐字段精确重建后，S只沿冻结D池的同一64项次序/分数，把formed交付一对一换成该锚点的完整原话，并联合检查formed与raw资格。不加支持/邻居，不截断或补搜。全部576包先封存，随后才读gold；8个原生命周期位置仍not_run，与未使用的8个确认家族不同。

将旧 `allowed_uses` 的明确声明作现代derived-use保守上界时，32份实际完整读集的交集全部只有explicit_lookup。原话权限不自动授予派生权限；没有明确映射就没有新授权，核心是在正确执行契约。这些混合读集对应88个ordinary查询位置；使用其派生输出/搜索线索时，完整读集映射不相容。其中67个D池含formed评分项，2-doc/8-doc实际选formed的位置为56/59。这不是对全部ordinary查询或独立获准R原话的否定，核心/R路径没有因此被判定出错。8个真实explicit_lookup位置也没有因此取得语义采用资格。两个容量档沿用原名ordinary/explicit，**档名不改变查询用途**。

另做的metadata-only ordinary cohort保留了64/64个正例的完整登记源支持组，原次序、时钟及文本字节哈希均不变。它未发送、未生成，旧混合响应也未被冒充为窄读集产物。此结果仅支持下一步单独验证按用途组织形成输入，不认证模型理解、反例/歧义消解或抽取正确。

## 表示结果与逐项损失

以下分母始终为64个正例；完整组指某个预登记共同支持组所需的全部原始来源实际入包，不是回答正确率：

| 容量档 | R完整登记原源组 | S完整登记原源组 | S相对R gain/loss |
|---|---:|---:|---:|
| 2-doc /512tokens/4096bytes | 50/64 | 54/64 | 6/2 |
| 8-doc /1024tokens/8192bytes | 58/64 | 62/64 | 4/0 |

全部192个S包的选中锚点次序和D相同；实际预算省略只触及文档上限，收益不是缩短正文后多塞文档。R→S发生序列化变化的包分别为34/49个。主要锚点代理为R53/58、S57/62；不能把命中锚点当完整依据。

两项2-doc损失必须保留：`f12-s2-q2`继承D的新40/旧45尺寸竞争，挤掉含“不带流苏/颜色未定”的原话；`f16-s2-q2`仍带叶子印记朝上及同一家庭规则重启原话，却漏掉登记的命名游戏锚点，不能说叶子方向丢失或回答已错。`f03-s1-q2`的gain只是补登记先行词，R原已带WAV/关闭自动音量取值。全部8个独特gain/loss位置由知晓臂别与gold的父代理复核，非人类盲评。

日文源→中文查询44项的完整组为2-doc33→38、8-doc38→42；中文源→日文查询20项为17→16、20→20。s2不变24项的2-doc为18→17，不能用总增益掩盖分层退步。S交付原语言，但分数继承旧formed表示，含已知译文截面f02-s1、f05-s2、f13-s1、f14-s1；这不是新的纯Jina跨语言成绩。

16个未知新对象查询在各臂两档均非空，未测模型是否懂“未知”；8个ordinary用途排除控制的目标均未交付。8个explicit_lookup控制的目标原话交付数为2-doc R3/S2、8-doc R3/S3。这些是曝光/材料结果，不是实际回答错误、打扰或使用收益。

## 成本、判线与下一步

全96个实际查询统计，p95为nearest-rank `ceil(.95*N)`，计完整序列化包：

| 容量档 | R tokens中位/p95 | 记录D tokens中位/p95 | S tokens中位/p95 |
|---|---:|---:|---:|
| 2-doc | 122.5/156 | 163.5/251 | 125/143 |
| 8-doc | 229.5/544 | 322.5/615 | 248/545 |

预登记的每档总完整组数不低于R、token中位/p95不高于D的表示兴趣条件通过；不是逐项支配、语义资格或普通生产可用。S比D轻，但不是普遍比R省。D只数实际可见raw原话时为22/25组，这不是D的语义正确率/充分性，不能用来声称S修复多少错误。

本次10个选择与4个指标单元测试通过，父代理独立数值与全部配对核对一致。172份原锁和576包经验证不变，未新增受测形成/角色回复/embedding/检索搜索/API调用，也未打开SQLite；计数针对受审计进程与代码路径，不是机器全局遥测。父代理/Sol做了非盲来源复核，不把它当作受测模型答复或独立人类盲评。离线JSON/哈希/packing/tokenizer墙时4.514632秒不是检索、首字/首音或200ms证据，也不取消旧D形成与索引成本。

下一步应单独验证按用途组织形成输入，并在另行获准的强模型实际使用/答复测试中验证依据是否用对、旧新冲突与未知对象是否处理正确、覆盖/打扰和实际等待。完整温冷MVP仍未交付；不调参加臂，不重命名复用旧混合响应，不发送暂缓Flash A/B，不使用保留确认家族。

## 本地证据与锁

原始证据仅留本地 [`memory-source-grounded-replay-20261112`](../../../amadeus-public-dev/build/memory-source-grounded-replay-20261112/)：

- [完整报告](../../../amadeus-public-dev/build/memory-source-grounded-replay-20261112/REPORT.zh.md)、[执行说明与只读verifier](../../../amadeus-public-dev/build/memory-source-grounded-replay-20261112/README.md)、[验证回执](../../../amadeus-public-dev/build/memory-source-grounded-replay-20261112/verification.json)。
- [逐查询JSON](../../../amadeus-public-dev/build/memory-source-grounded-replay-20261112/results/per-query.json)、[CSV](../../../amadeus-public-dev/build/memory-source-grounded-replay-20261112/results/per-query.csv)、[汇总](../../../amadeus-public-dev/build/memory-source-grounded-replay-20261112/results/summary.json)、[用途/cohort审计](../../../amadeus-public-dev/build/memory-source-grounded-replay-20261112/results/purpose-and-cohort-audit.json)、[全部配对](../../../amadeus-public-dev/build/memory-source-grounded-replay-20261112/results/paired-comparisons.json)。
- [父代理包完整性](../../../amadeus-public-dev/build/memory-source-grounded-replay-20261112/parent-packet-integrity.json)、[独立指标](../../../amadeus-public-dev/build/memory-source-grounded-replay-20261112/parent-metrics.json)、[全部配对评审](../../../amadeus-public-dev/build/memory-source-grounded-replay-20261112/parent-paired-review.json)。
- [封包seal](../../../amadeus-public-dev/build/memory-source-grounded-replay-20261112/packet-seal.json) SHA256：`b93b7baa50113846f6596d00504698f8b7728dd769a0a4b6184649533f0b8619`。
- [选择代码锁](../../../amadeus-public-dev/build/memory-source-grounded-replay-20261112/code-lock.json) SHA256：`a1a1a7ec997623e8e4e02a9ccb2e766c21d848baba0c643395837d5d9fa5aff3`。
- [最终147文件manifest](../../../amadeus-public-dev/build/memory-source-grounded-replay-20261112/DELIVERY-MANIFEST.json) SHA256：`6d35258cea29137057285c03250945c3e9d00facc232a2351b6263956a47b885`。实验冻结在文档staging之前；本文件不改变实验代码、数据或结果。
