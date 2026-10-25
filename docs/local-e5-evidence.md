# Bounded local e5 admission evidence

Checked 2026-10-26 using only the existing local
`intfloat/multilingual-e5-small` snapshot
`614241f622f53c4eeff9890bdc4f31cfecc418b3`. Configuration: 384 dimensions,
mean pooling from the snapshot, L2 normalization, CPU SentenceTransformer,
`query: ` / `passage: ` prefixes, and 512 tokens including special tokens.
Runtime: Windows AMD64, Python 3.12.10, SQLite 3.49.1, NumPy 1.26.4,
sentence-transformers 5.5.1, transformers 4.57.6, tokenizers 0.22.1,
Torch 2.6.0+cu124 (CPU inference).

`tests/local_e5_smoke.py` retains six synthetic memories and eighteen query
cases. Run it with an existing snapshot path and `--version` identifying this
configuration. It never downloads a model or reads Host Sessions. Passing this
script means its stated regression assertions passed, not eighteen successful
recalls or a retrieval-quality benchmark.

The provisional `.84` automatic gate is deliberately conservative for this exact
configuration: actual cosine must reach it; a fused rank or lexical match cannot
substitute. Core `recall` remains rank-only candidate search by default. Hosts
must explicitly choose admission policy for other models/configurations rather
than inherit this value. No score is a probability, universal calibration, or
guarantee about unseen queries. Explicit list/detail/candidate search remains
available when automatic admission misses a saved fact.

The saved synthetic statements are:

| ID | Statement |
| --- | --- |
| 0 | 週末は日本語の面接の練習をしたいです。 |
| 1 | 私は毎朝コーヒーを飲みます。 |
| 2 | I prefer concise answers with a short example. |
| 3 | My Python project uses PostgreSQL for persistent storage. |
| 4 | I am allergic to peanuts. |
| 5 | I take a train to work on weekdays. |

Representative measured results (complete query cases remain in the script):

| Query | Intended cosine | Highest other cosine | Admitted at .84 |
| --- | ---: | ---: | --- |
| 周末我想练习日语面试 | .916147 (0) | .837985 (1) | 0, with zero lexical hits |
| Can we rehearse questions for my Japanese job interview this weekend? | .870158 (0) | .799496 (2) | 0 |
| How should you format your explanation for me? | .841641 (2) | .798461 (0) | 2 |
| Which database do I use in my Python project? | .865456 (3) | .762284 (0) | 3 |
| What do I drink in the morning? | .841609 (1) | .823053 (0) | 1 |
| What do I usually drink each morning? | .830001 (1) | .798934 (0) | Empty: valid paraphrase missed |
| Which foods should I avoid because of my allergy? | .823462 (4) | .780497 (0) | Empty: indirect relevance missed |
| What am I allergic to? | .838912 (4) | .789974 (0) | Empty: direct saved-fact question missed |
| 你记得我对什么过敏吗 | .782847 (4) | .807025 (1) | Empty: direct cross-language question misranked |
| How do I commute to my workplace? | .790504 (5) | .805160 (0) | Empty: intended fact misranked |
| What is my usual way of getting to work? | .800432 (5) | .822011 (0) | Empty: direct saved-fact question misranked |

All seven unrelated cases select nothing at `.84`; their highest score is
`.823728` (generic request to understand an error message). The unrelated
PostgreSQL query shares a meaningful term with statement 3 but reaches only
`.807404` and is not automatically admitted. A global cutoff cannot repair the
documented misrankings. These small synthetic cases justify only a provisional
precision-oriented policy with known recall losses, not a broad quality claim.

The same run checked long code/path and Chinese/Japanese inputs. Inputs of
12,000 and 5,700 codepoints became 1,192 and 874 codepoints respectively, each
measuring exactly 512 actual prefixed tokenizer tokens. The prepared text was
successfully embedded. Current query input occupied the budget before optional
recent context. These are tokenizer checks, not response-model prompt budgets.

The file-based run completed in 36.266 seconds including one model load. This
duration is an observation, not a latency target or benchmark result.
