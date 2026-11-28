# Eidema

**Memory & Persona Runtime for AI Agents**

Eidema is a project for persistent memory and persona continuity in AI applications. It originates in [Amadeus](https://github.com/Code-Amadeus/Amadeus), with reuse by other host applications as a design goal.

## Status

**0.2.0 Alpha.** Eidema is an independently installable library. The release wheel
works with Python 3.10+ and SQLite 3.42+ built with FTS5. Install the wheel into
your application's virtual environment with `python -m pip install <wheel>`.
Use the [memory API](docs/m1-api.md) for saved notes and the
[evidence API](docs/evidence-api.md) for source-backed reads, derived memories and
invalidation. The host supplies identity, source permissions and any optional
embedding or formation provider.

The package code is licensed under [Apache-2.0](LICENSE). Models and their
weights are obtained separately under their respective licenses.

Start with [the current architecture and implementation (中文)](docs/architecture-and-status.md): what the local reference integration actually does, what is gated, and what remains design.

**M1 implementation.** An independently installable Python package now implements
explicit remembering, inspection, correction, forgetting and hybrid recall in one
local SQLite database. See the [M1 API and deployment contract](docs/m1-api.md) and
[approved scope](docs/m1-scope.md). The API is an initial integration contract.

The runtime uses **Python + SQLite**, with authoritative memories, minimal save
receipts, external-content FTS5 and versioned embedding BLOBs in one database per
dataset. Multilingual semantic retrieval is the default channel alongside FTS;
missing or loading local embeddings are reported as degraded coverage.

The first version focuses on **memory**. Host applications continue to use their existing persona settings and response models. Relationship modeling, learned interaction habits, and automatic persona evolution are future work.

**Local evidence-delivery foundation (schema12, not deployed).** Complete source
records, Host-rendered UTC record time and atomic raw-source/Memory/output read
sets now share the existing lifecycle. Parent verification passed 872 tests;
this is mechanical qualification, not semantic adoption or reply accuracy.
See the [Evidence API](docs/evidence-api.md) and [implementation review (中文)](docs/progress/2026-11-14-evidence-delivery.md).

## V1 scope

- Cross-session recall with identifiable sources and explicit access scope.
- User-directed remembering, inspection, correction, and forgetting.
- Bounded, restartable background embedding indexing; automatic memory formation
  and consolidation remain disabled in production; isolated formation and lifecycle
  foundations are documented separately from semantic qualification.
- Invalidation of changed or forgotten memory versions, their indexes and known output dependencies, with Host checks on in-flight work.
- Integration with host-owned identity, permissions, and authoritative state.

M1 establishes the explicit-memory lifecycle; automatic formation remains a later milestone.

Remembering a shared event does not imply computing a relationship state. Explicit user preferences can be retained without inferring a personality or relationship change.

Deleting a chat retains explicitly saved memories through minimal save receipts, authorized by the host and stored atomically with the memory in Eidema. Forgetting is a separate operation. Response preferences can be saved as explicit notes. Candidate review, stable adoption and a per-turn view are design proposals. Persona definitions and host-executed settings remain host-owned. Memory text never acquires system-level authority.

## Design documents

- [Evidence delivery and time ownership (中文, 2026-11-14)](docs/design/v1-evidence-delivery-and-time.md) — exact quote anchors versus complete authorized evidence, Host clocks versus reported event time, and worked P4 successes/failures. Local mechanical implementation is verified; neither P4 arm qualified for automatic adoption.
- [V1 memory responsibilities and boundaries (中文)](docs/design/v1-memory-boundaries.md) — agreed product scope, ownership, lifecycle, acceptance journeys, and open design questions.
- [Persistent-agent scheduling boundaries (中文)](docs/design/persistent-agent-scheduling.md) — future host-owned scheduling, durable work, and its separation from memory maintenance.
- [V1 data and runtime proposal (中文)](docs/design/v1-data-runtime-proposal.md) — local Amadeus deployment, retrieval baseline, background costs, and the reasoning for Python + SQLite.
- [V1 data model (中文)](docs/design/v1-data-model.md) — proposed fields, related tables, and worked examples for remembering, correcting, and forgetting.
- [V1 retrieval and context proposal (中文)](docs/design/v1-retrieval-context.md) — FTS5 and multilingual vectors, Chinese-to-Japanese retrieval, context selection, and experimental token and latency budgets.
- [Benchmark references and coverage gaps (中文)](docs/design/benchmark-references.md) — useful external tasks, metrics, and limits; no evaluation runs or custom benchmark design.
- [Runtime paths and persona interaction notes (中文)](docs/design/runtime-paths-discussion.md) — proposed hot, warm, and cold responsibilities, including contextual reasoning and temporary salience; still open for discussion.
- [Memory/persona research comparison, 2026-11-06 (中文)](docs/research/memory-persona-landscape-2026-11-06.md) — current implementation, representative projects, recent papers, and evidence limits.
- [C1 event-mixing diagnostic protocol (中文)](docs/experiments/c1-event-mixing-protocol.md) — bounded post-retrieval controls; no production-policy changes.
  [Infrastructure-only execution amendment (中文)](docs/experiments/c1-event-mixing-infrastructure-amendment.md) records three preserved network failures and one explicit rerun.
  [Diagnostic results (中文)](docs/experiments/c1-event-mixing-results.md) preserve all failures and uncertain judgments; C1 remains open.
- [Hindsight C1 selector protocol (中文)](docs/experiments/c1-hindsight-selector-protocol.md) and [measured results (中文)](docs/experiments/c1-hindsight-selector-results.md) — native Recall pruning, evidence use, and incremental CPU/GPU latency.
- [Held-out evidence-use protocol (中文)](docs/experiments/heldout-evidence-use-protocol.md) and [paired results (中文)](docs/experiments/heldout-evidence-use-results.md) — does a change to the existing answer instructions prevent event mixing without extra calls?
- [Offline source-to-answer and delivery audit (中文)](docs/experiments/source-to-answer-and-delivery-audit.md) — provenance through the memory panel and SQLite, per-reply evidence, and Host delivery when a lookup is promised but not requested.

The M1 contract documents implemented behavior and its limits. The broader design
documents include deferred raw-source search, automatic formation and persona
directions; their proposed tables and budgets are not all implemented.

Memory selection and injection should account for interaction and persona,
alongside factual recall. The three runtime paths remain discussion notes.

The 2026-10-26 M1 scope fixes the explicit-memory integration contract.
Candidate-review schemas and standing-set interfaces remain open. A license has
not yet been selected; reuse is a design goal, not an assertion that an
open-source license has already been granted.

## Direction

Memory and persona are intended to work together within one project. V1 establishes the source, scope, validity, and retrieval foundations that later persona features can consume.

The host remains responsible for identity, access grants, execution permissions, and authoritative application facts. Model-generated interpretations do not create execution authority.

Amadeus is a persistent agent. A dedicated host scheduling and persistent-runtime component is a future requirement; schedule definitions, triggers, recovery, and work dispatch remain separate from Eidema's memory maintenance.

Eidema will draw on established memory-system designs and reuse suitable infrastructure components while maintaining its own product semantics.

V1 targets local Amadeus first. Original-source retrieval and explicit memory form the primary comparison baseline; extraction and consolidation must demonstrate their benefit. Memory evaluation includes behavioral precedent and persona continuity as well as recall quality.

## 中文简介

Eidema 是一个面向 AI 应用的记忆与人格项目，起源于 Amadeus，并以独立复用为设计目标。

**第一版先解决记忆。** 人格沿用宿主现有配置；关系状态、互动习惯成长与自动人格演化后置。用户应能跨会话召回、查看、纠正和遗忘记忆，后台形成与整理应具有清楚的范围和成本边界。

先看[记忆系统的架构与实现现状](docs/architecture-and-status.md)：显式记忆哪些已经可用，温路径、冷路径和人格哪些还没有实现。

M1 已实现 Python + SQLite 显式记忆生命周期、FTS 与多语言语义召回。
语义能力缺失或索引未就绪会明确报告降级，不冒充完整召回。安装及接口见
[M1 契约](docs/m1-api.md)；自动形成、候选采用与人格成长仍后置。

初版先服务本地 Amadeus，并保留其他宿主接入能力。[数据与 runtime 讨论稿](docs/design/v1-data-runtime-proposal.md)记录技术方向；[初版数据模型](docs/design/v1-data-model.md)细化同一 SQLite 数据库内各表的字段与关系，表结构和 API 尚未冻结。

删除聊天保留此前明确保存的记忆，遗忘是独立操作。保存凭据由 Host 核准，与记忆一起存入 Eidema。当前可将回复偏好手动保存为笔记；候选审查、稳定采用和每轮视图仍属设计。人设定义及 Host 执行的语言、TTS、权限等设置仍由宿主管理。[检索与上下文方案](docs/design/v1-retrieval-context.md)说明候选、采用视图与主模型上下文的关系。

当前初稿暂留待进一步思考。[Benchmark 参考](docs/design/benchmark-references.md)记录可借鉴指标与覆盖缺口；[热、温、冷路径讨论](docs/design/runtime-paths-discussion.md)保留记忆与人格共同影响提取、注入和交互的方向，尚不冻结架构。

### Exclusive source-policy recovery ownership

`source_policy_recovery_owner(path)` is a maintenance context manager for an
existing file-backed store. It acquires the same nonblocking singular owner as
`MemoryStore` and yields the resolved path. It does not open SQLite, initialize
schema, migrate, checkpoint or clean up data. A live core owner causes
`MemoryConflict("store_already_owned")`; missing/in-memory stores are rejected.
The Host must verify readable consistent core authority and configured identity,
preserve original database/policy files and SQLite auxiliaries, and rebuild only
derived source policy under this context. It never authorizes clearing unknown
exclusions, rebinding another identity, or repairing unreadable core data.

## Historical public progress — 2026-11-11

The following documentation was merged from the public branch. It describes the
2026-11-11 research and publication boundaries; the independently installable local
SDK described above has progressed beyond that dated public report.

- [Current progress and implementation boundaries (中文)](docs/progress/2026-11-11-status.md)
- [Important decisions and their limits (中文)](docs/progress/2026-11-11-decisions.md)
- [Selected measurements, denominators and caveats (中文)](docs/progress/2026-11-11-evidence.md)
- [Next implementation steps (中文)](docs/progress/2026-11-11-next-steps.md)
- [Reading Anthropic's “The components of agent memory” (中文)](docs/research/2026-11-11-agent-memory-components.md)
