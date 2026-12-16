# Cairn

A reading feed for AI/ML papers. A daily pipeline ranks new work from
[OpenAlex](https://openalex.org); the app shows the ranking, explains it, and
keeps your saved papers and notes in the browser.

Live: https://sandeep-136.github.io/cairn/

## How it works

```
OpenAlex API ──► pipeline.py ──► api/v1/*.json ──► app.js (static, no server)
                  (daily, GitHub Actions)            saved papers in IndexedDB
```

**The pipeline** (`pipeline.py`, standard library only) queries OpenAlex once per
topic, keeps only papers that pass a relevance gate (every requirement group for
a topic must appear in the title or abstract), dedupes by id and by title, scores
what is left, and writes a materialised, versioned API:

| File | What it holds |
| --- | --- |
| `api/v1/feed.json` | the ranked items, full records so the client can filter offline |
| `api/v1/topics.json` | topics and their counts |
| `api/v1/digest.json` | per-topic summary and the new entries since the last run |
| `api/v1/meta.json` | run time, source, window, counts, per-topic errors |

**The score** is `0.45 × recency + 0.30 × citations + 0.25 × topic match`, each
part bounded to 0..1 and shown in the paper view, so the ranking is inspectable
rather than a black box. Recency decays with a 14-day half-life; citations are
log-scaled; topic match is the share of a topic's requirement groups the paper
satisfied.

**The app** (`app.js`, no framework, no build step) reads that API and keeps
saved papers plus notes in IndexedDB. A service worker caches the shell and the
last good API responses, so the feed opens offline and the offline banner says so.

## What is real and what is limited

- Real data: every paper, author, venue and citation count comes from OpenAlex,
  fetched by the pipeline. Nothing is written by hand.
- Citation counts are near zero for papers this new. That is the data, not a bug:
  the score weights citations least of the three parts for exactly that reason.
- The relevance gate is keyword-based. It removes most off-topic results from a
  generous search API, but it is not a classifier, and a paper that mentions the
  right words in passing can still get through.
- "New" means "not seen by a previous run", tracked in `state/seen.json`. The
  first run marks everything new.
- Saved papers and notes live in this browser only. Clearing site data loses
  them; the export button in Saved writes Markdown first.

## Tests

```
python3 -m unittest test_pipeline -v
```

18 tests, no network: abstract reconstruction from OpenAlex's inverted index,
normalisation with missing fields, dedupe by id and by title, the relevance gate,
score bounds and monotonicity, feed ordering and the new flag, digest counts, and
an end-to-end run against a faked fetch including a failing topic.

## Run it locally

```
python3 pipeline.py .          # writes api/v1/*.json
python3 -m http.server 8080    # then open http://localhost:8080
```

A project by Sandeep Sagar
