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

## Explicit recall in Amadeus

| Run | Earlier configuration | Candidate | How to read it |
| --- | ---: | ---: | --- |
| LongMemEval-S development regression, Nov 28 | 48/79 (60.8%) | **64/79 (81.0%)** | Same questions and time cutoffs. Twenty-five were used in earlier development comparisons. |
| LongMemEval-S independent holdout, Nov 27 | 26/38 (68.4%) | **29/38 (76.3%)** | Main set with a strict grounding requirement. Seven additional controls are reported separately. |
| Amadeus synthetic development dialogue | — | **18/24 (75.0%)** | Prior live explicit-recall result. Candidate replay preserved the requests, evidence reads and visible replies across 36 turns. |

The public runs used selected questions from the cleaned LongMemEval-S release.
The research candidates used CPU Jina ONNX Q4 retrieval and GPT-6.1 Terra
(`gpt-6.1-terra`, reasoning effort `none`) with the Amadeus/Kurisu role and
host prompt. The host used question-time cutoffs, delivered up to eight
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

### Latency and usage

The 79-question research run settled **185 API requests**, comprising 79
explicit-recall evidence-selection requests and 106 role requests. The latter
include 27 responses after a supplemental lookup. The estimated API cost
upper bound was **US$1.57067** at uncached rates. The remote evidence-selection
stage took **2.87 s p95** under those conditions. This is one stage of explicit
recall. Local retrieval, time to first visible text, and time to first audio
have different measurement boundaries.

The published SDK has no universal end-to-end latency figure. Ordinary chat
latency, natural use, user-facing audio delay and formation quality require
their own evaluations. These public aggregates describe the pinned research
runs. The scored per-request traces and the internal synthetic suite are
currently retained as project audit evidence.
