# Eidema

**面向持久 AI Agent 的可溯源记忆运行库**

[0.2 Alpha](https://github.com/Code-Amadeus/Eidema/releases/tag/v0.2.0-alpha.1) ·
[快速开始](#快速开始) · [架构](#架构) · [使用成本](#使用成本) · [评测](#评测) ·
[Amadeus](https://github.com/Code-Amadeus/Amadeus) · [English](README.md)

一段对话结束后，桌面伙伴仍应能在需要时找回过去的原话，理解用户后来更正了什么，并在来源撤回后停止使用相关内容。Eidema 最初为 Amadeus 开发，可独立集成到其他宿主。它用本地 SQLite 保存记忆状态，以可替换的接口接入嵌入和形成模型。

## 可以做什么

- 保存、查看、更正和遗忘有作用域的笔记。用户明确保存的笔记可独立保留。由来源派生的笔记随必要来源及授权变化而失效。
- 用 FTS5 和可选的语义模型查找笔记及获准的会话原话。交付材料时可保留原文、来源版本、说话者与已知时间。
- 登记回答用过的记忆、来源和前序回答版本。宿主可据此在交付及后续构造历史时复核有效性。
- 将已提交的对话增量交给有预算、可恢复的后台形成与比较任务。模型提出候选并提供依据，宿主选择模型、调度任务并决定采用策略。

## 快速开始

需要 **Python 3.10+** 和启用 FTS5 的 **SQLite 3.42+**。在虚拟环境中安装 [GitHub Release 的 wheel](https://github.com/Code-Amadeus/Eidema/releases/tag/v0.2.0-alpha.1)。

```sh
python -m pip install "https://github.com/Code-Amadeus/Eidema/releases/download/v0.2.0-alpha.1/eidema-0.2.0a1-py3-none-any.whl"
```

[最小 Python 示例](README.md#quick-start)演示保存笔记后重开数据库并查回。基础示例只用本地词法检索，无需模型或 API 密钥。要接入自己的应用，从[笔记生命周期](docs/m1-api.md)、[原话检索](docs/retrieval-api.md)和[持久宿主示例](docs/persistent-host.md)开始。

Eidema 0.2.0a3 使用 SQLite schema 20。笔记、作用域、检索和依据是主要接入接口。形成、比较和调度仍是 0.x 实验接口。设计、实验、进度与评审目录保留各阶段的研究快照。[SDK 测试](https://github.com/Code-Amadeus/Eidema/actions/workflows/ci.yml)

`LookupEngine` 交付经宿主复核的笔记和会话原话。宿主提供原话读取、权限检查和角色提示。需要用本机 CPU 运行已有 ONNX 权重时，可安装 `eidema[onnx]`。[检索和 ONNX 接入说明](docs/retrieval-api.md)

## 架构

[![Eidema 架构图，包含宿主、Eidema 核心和模型适配器](assets/architecture-overview-crt.svg)](docs/architecture.md)

Amadeus 管理会话原文、用户与角色身份、权限、人格配置及对话交付。Eidema 管理记忆状态、可重建索引和版本依赖。形成模型可在独立后台任务中处理获准材料，宿主决定调用本地或远端模型。Amadeus 的研究候选使用本地 Jina ONNX Q4 检索。日常聊天主动使用记忆和人格成长仍在研究阶段。

[架构与代码入口](docs/architecture.md)对应热查阅、温形成和冷比较的职责。

Amadeus 使用的 Jina ONNX Q4 权重单独下载，适用 [CC-BY-NC-4.0 非商用许可](https://huggingface.co/jinaai/jina-embeddings-v5-text-nano-retrieval/blob/ac5d898c8d382b17167c33e5c8af644a3519b47d/README.md)。Eidema 的 Apache-2.0 wheel 支持纯词法检索，也可以使用宿主提供的嵌入模型。

## 使用成本

SQLite 存储和本地检索无需调用 API。Amadeus Alpha 候选在用户启用后用 DeepSeek Flash Low 做后台形成。此前包含形成和比较的 **32 次合成后台请求**中，**70.5% 的输入 token 命中缓存**。按记录时的闲时价换算，合计约 **¥0.63**，每次约 **¥0.02**。[成本明细](docs/benchmarks.md#deepseek-flash-background-cost)

## 评测

以下是 **Amadeus 显式回忆整链**的开发结果，含宿主选材、Eidema 和实际角色回答。两轮公开评测使用 LongMemEval-S 的不同子集，远端选材和角色实答均使用 OpenAI GPT-6.1 Terra（推理等级 `none`）。每次最多交付八组依据，允许一次有新依据的补查。

| 评测 | 较早方案 | 当前研究候选 |
| --- | ---: | ---: |
| LongMemEval-S 同题开发回归 | 48/79 | **64/79（81.0%）** |
| LongMemEval-S 独立留出主对照 | 26/38 | **29/38（76.3%）** |
| Amadeus 合成开发对话 | — | **18/24（75.0%）**，旧实答由同链路回放复现 |

79 题首包预算为 1,024 研究计数 token。本机查找 p50／p95 为 **65／84 ms**，显式回忆的远端选材为 **1.95／2.87 秒**。全批 185 次请求合计 **1,215,688 输入／10,212 输出 token**。在留出的 45 个对照位置上，多答全 3 题的同时，输入 token 增加了 **34%**。

发布 wheel 单独通过 **974 项 SDK 测试**。[评测报告](docs/benchmarks.md)列出时序、多会话和更新分项，说明题集、预算、评分与延迟口径。

## 许可

SDK 采用 [Apache-2.0](LICENSE)。模型和权重按各自许可配置。
