# Eidema benchmarks and release validation

This report records two kinds of evidence. SDK tests cover the released Python
library. Recall evaluations cover earlier Amadeus research builds that combine
a host, Eidema, retrieval and a remote answer model.

## Standalone SDK validation

The [Eidema 0.2 Alpha wheel](https://github.com/Code-Amadeus/Eidema/releases/tag/v0.2.0-alpha.1)
is built from source commit `fcded43c98faf9f1618e0ea6f8eaf5a01272610f`.
The standalone suite passed **974 tests** on Windows with Python 3.12.10.
Two offline builds from the tagged source produced byte-identical wheels.
The release includes the checksum and build provenance.

To rerun the SDK tests, check out the release tag in a fresh environment with
SQLite 3.42+ and FTS5 installed through Python's SQLite build.

```sh
git clone --branch v0.2.0-alpha.1 https://github.com/Code-Amadeus/Eidema.git
cd Eidema
python -m pip install -e ".[test]"
python -m pytest -q
```

## DeepSeek Flash background cost

The Amadeus Alpha candidate uses DeepSeek Flash Low for opt-in background
formation and comparison. SQLite and the local embedding path make zero API
calls. Role replies use the Host's configured model and its own rate.

A synthetic research run on 2026-11-16 settled **32 Flash Low requests**,
18 for formation and 14 for cold comparison. The token totals come from
the provider's archived usage fields.

| Measured usage | Total |
| --- | ---: |
| Cached input tokens | 32,000 |
| Uncached input tokens | 13,398 |
| Input cache hit rate | **70.5%** |
| Output tokens, including reasoning | 154,621 |

Using DeepSeek's published pricing checked on 2026-11-28, off-peak rates are
CN¥0.02 per million cached input tokens, CN¥1 per million uncached input
tokens and CN¥4 per million output tokens. The recorded usage would cost
**CN¥0.632522 at off-peak rates**, about **CN¥0.02 per request**. The
same usage at peak rates would cost **CN¥1.265044**.
[DeepSeek pricing](https://api-docs.deepseek.com/zh-cn/quick_start/pricing/).

The run repeated synthetic snapshots, so its prefix reuse is specific to
that workload. Output made up most of its estimated cost. In the separate
two-request Alpha package smoke test, 736 input and 1,047 output tokens work
out to **at most CN¥0.004924 at off-peak prices**, estimating every input
token at the miss rate. Actual cache discounts depend on the provider's
reported hit and miss counts.
[DeepSeek cache accounting](https://api-docs.deepseek.com/zh-cn/guides/kv_cache/).

## Explicit recall in Amadeus

| Run | Earlier configuration | Candidate | How to read it |
| --- | ---: | ---: | --- |
| LongMemEval-S development regression, 2026-11-28 | 48/79 (60.8%) | **64/79 (81.0%)** | Same questions and time cutoffs. Twenty-five were used in earlier development comparisons. |
| LongMemEval-S independent holdout, 2026-11-27 | 26/38 (68.4%) | **29/38 (76.3%)** | Main set with a strict grounding requirement. Seven additional controls are reported separately. |
| Amadeus synthetic development dialogue | — | **18/24 (75.0%)** | Prior live explicit-recall result. Candidate replay preserved the requests, evidence reads and visible replies across 36 turns. |

The public runs used selected questions from the cleaned LongMemEval-S release.
The research candidates used CPU Jina ONNX Q4 retrieval. Evidence selection
and answer generation both used OpenAI GPT-6.1 Terra (`gpt-6.1-terra`, reasoning
effort `none`) with the Amadeus/Kurisu role and host prompt. The host used
question-time cutoffs, delivered up to eight
evidence groups, and allowed up to one supplemental lookup when it produced new
permitted evidence. Development and holdout cohorts used their own baselines.
[LongMemEval dataset and official evaluation](https://github.com/xiaowu0162/LongMemEval).

Each scored position came from one run of the configured interaction, including
any authorized continuation. The project graded what the user would actually
see, following the archived case criteria. Codex reviewed the paired answers
with arm labels hidden. The development count includes correct abstentions.
The holdout main count requires both a complete answer and supporting evidence.
These are project-scored subsets. Full official-suite and same-protocol
comparisons with other projects are future work.

### Development regression by task

| Category | Earlier | Candidate |
| --- | ---: | ---: |
| Multi-session | 1/12 | **7/12** |
| Temporal reasoning | 3/7 | **6/7** |
| Knowledge updates | 6/12 | **11/12** |
| Single-session preferences | 5/12 | **8/12** |
| Single-session user facts | 10/12 | 10/12 |
| Single-session assistant facts | 11/12 | 11/12 |
| Abstention where evidence was insufficient | **12/12** | 11/12 |
| **All main cases** | **48/79** | **64/79** |

The candidate was the Host runtime bundle `7632424925b1`. Its abstention
regression used the location of one event to answer a question about another.
One improvement also exposed conflicting dates in the source history. The
reported score retains the archived benchmark rubric for both cases.

### Independent holdout

The Nov 27 candidate `c1bec40d1681` improved multi-session recall from
**5/12 to 7/12** and kept strict temporal reasoning at **8/9**. Both
configurations correctly withheld an unsupported answer in all **4/4** unknown
cases and **3/3** cases whose evidence arrived after the question. These seven
controls sit outside the 38 main cases.

## Evidence budget

Both public runs allowed at most **eight evidence groups, 1,024 research
tokens and 8,192 bytes** in the first delivery. The 79-question run allowed one
continuation when the Host obtained new authorized evidence. The continuation
could use up to **1,536 research tokens** within the same group and byte
bounds. Observed first deliveries peaked at 1,021 research tokens and
4,293 bytes. The 27 continuations peaked at 1,416 research tokens and 5,945
bytes. Research tokens measure the evidence pack. Provider usage also counts
the system prompt, role context, selection inputs and outputs.

## Latency and API usage

| Metric | 79-question candidate | 45-case holdout B | 45-case holdout C |
| --- | ---: | ---: | ---: |
| Local lookup p50 / p95 | 65 / 84 ms | 61 / 86 ms | 64 / 83 ms |
| Remote evidence selection p50 / p95 | 1.95 / 2.87 s | 1.69 / 2.47 s | 1.77 / 2.73 s |
| Host lookup validation to evidence ready p50 / p95 | 2.15 / 3.09 s | 1.74 / 2.55 s | 1.93 / 2.93 s |
| Selector / role API requests | 79 / 106 | 40 / 52 | 40 / 53 |
| Settled input tokens | 1,215,688 | 455,911 | 612,141 |
| Settled output tokens | 10,212 | 4,648 | 4,668 |
| OpenAI experiment cost upper bound at uncached rates | US$1.57067 | US$0.59313 | US$0.78852 |

Each holdout column includes all 45 attempted cases, including controls.
The remote-selection time uses the requests that actually ran, 79 or 40
per arm as shown. In the paired holdout, C gained three grounded answers.
It used 156,230 additional input tokens across the 45 cases. Median
validation-to-evidence time rose from 1.74 to 1.93 seconds. The wider
remote selection step accounts for most of the extra token use.

Local lookup measures the Host retrieval stage with the prepared CPU index.
Remote selection measures dispatch through completion of the evidence
selector. Validation-to-evidence includes authorized packing and ends before
the role's next response. Screen first text and first audio include further
stages. Ordinary-chat incremental latency and formation quality have separate
acceptance runs. The OpenAI cost estimates use the run's uncached accounting
rates. The 79-question run reported 365,118 cache-hit input tokens out of
1,215,688, all in role requests.
Each public run had a hard ceiling of US$11, shared across both arms in
the holdout. The table uses settled requests.
The raw request traces and synthetic suite are retained as project audit
evidence.
