"""Cairn daily pipeline.

Fetches recent work from OpenAlex for a fixed set of topics, normalises it,
dedupes it, scores it, and writes a versioned, materialised JSON API that the
static app reads:

    api/v1/meta.json    when it ran, what it covered, how many items
    api/v1/topics.json  the topic list with counts
    api/v1/feed.json    the ranked items (full records, so the client can filter offline)
    api/v1/digest.json  per-topic summary and the new entries since the last run
    state/seen.json     ids already seen, so "new since yesterday" is a real signal

Only the standard library is used, so the Action needs no install step.
"""

from __future__ import annotations

import json
import math
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timezone

SOURCE = "OpenAlex"
SOURCE_URL = "https://api.openalex.org/works"
MAILTO = os.environ.get("CAIRN_MAILTO", "sandeepsagarsagar37@gmail.com")
WINDOW_DAYS = 21
PER_TOPIC = 50
PIPELINE_VERSION = "1.0.0"

# Each topic is a search query plus the terms an item must actually contain to count.
# OpenAlex search is generous, so the gate below does the real relevance work: every
# group in "require" must match somewhere in the title or abstract.
TOPICS = [
    {
        "id": "rag",
        "label": "Retrieval-augmented generation",
        "query": "retrieval augmented generation",
        "require": [["retrieval"], ["augmented"], ["generation"]],
    },
    {
        "id": "tokenisation",
        "label": "Tokenisation",
        "query": "subword tokenization",
        "require": [["subword"], ["tokenization", "tokenisation", "tokenizer", "tokenizers", "bpe"]],
    },
    {
        "id": "calibration",
        "label": "Calibration and uncertainty",
        "query": "model calibration uncertainty",
        "require": [
            ["calibrated", "calibration", "uncertainty", "conformal"],
            ["language model", "llm", "transformer", "neural", "classifier", "prediction"],
        ],
    },
    {
        "id": "evaluation",
        "label": "Evaluation and benchmarks",
        "query": "language model evaluation benchmark",
        "require": [
            ["benchmark", "benchmarking", "evaluation", "evals"],
            ["language model", "llm", "transformer", "agent", "multimodal"],
        ],
    },
]

# Machine learning, so a phrase search does not pull in philosophy or hydrology.
ML_CONCEPT = "C119857082"

SELECT = "id,doi,title,display_name,publication_date,publication_year,cited_by_count,authorships,primary_location,concepts,abstract_inverted_index,type"


def abstract_from_inverted_index(index):
    """OpenAlex stores abstracts as {word: [positions]}; rebuild the text."""
    if not index:
        return ""
    slots = {}
    for word, positions in index.items():
        for pos in positions:
            slots[int(pos)] = word
    if not slots:
        return ""
    return " ".join(slots[i] for i in sorted(slots))


def _authors(raw):
    out = []
    for authorship in raw.get("authorships") or []:
        name = (authorship.get("author") or {}).get("display_name")
        if name:
            out.append(name)
    return out


def _venue(raw):
    location = raw.get("primary_location") or {}
    source = location.get("source") or {}
    return source.get("display_name") or None


def _url(raw):
    doi = raw.get("doi")
    if doi:
        return doi if doi.startswith("http") else f"https://doi.org/{doi}"
    return raw.get("id") or None


def normalise_work(raw, topic_id):
    """Map one OpenAlex record onto Cairn's item shape. Never raises on gaps."""
    title = (raw.get("display_name") or raw.get("title") or "").strip()
    if not title:
        return None
    published = raw.get("publication_date")
    concepts = [c.get("display_name") for c in (raw.get("concepts") or []) if c.get("display_name")]
    return {
        "id": (raw.get("id") or "").rsplit("/", 1)[-1],
        "title": title,
        "abstract": abstract_from_inverted_index(raw.get("abstract_inverted_index")),
        "authors": _authors(raw)[:8],
        "author_count": len(_authors(raw)),
        "venue": _venue(raw),
        "published": published,
        "cited_by": int(raw.get("cited_by_count") or 0),
        "doi": raw.get("doi"),
        "url": _url(raw),
        "type": raw.get("type") or "article",
        "concepts": concepts[:6],
        "topics": [topic_id],
    }


def topic_terms_matched(item, topic):
    """Which requirement groups this item satisfies, as a list of matched labels."""
    text = f"{item.get('title', '')} {item.get('abstract', '')}".lower().replace("-", " ")
    matched = []
    for group in topic.get("require", []):
        hit = next((term for term in group if term.replace("-", " ") in text), None)
        if hit:
            matched.append(hit)
    return matched


def matches_topic(item, topic):
    """True only when every requirement group matched. This is the relevance gate."""
    groups = topic.get("require") or []
    return bool(groups) and len(topic_terms_matched(item, topic)) == len(groups)


def _title_key(title):
    keep = [c.lower() for c in title if c.isalnum() or c.isspace()]
    return " ".join("".join(keep).split())


def dedupe(items):
    """Drop repeats by id, then by title, merging the topics each item matched."""
    by_id = {}
    for item in items:
        if not item:
            continue
        existing = by_id.get(item["id"])
        if existing:
            for topic in item["topics"]:
                if topic not in existing["topics"]:
                    existing["topics"].append(topic)
            continue
        by_id[item["id"]] = dict(item, topics=list(item["topics"]))

    seen_titles, out = {}, []
    for item in by_id.values():
        key = _title_key(item["title"])
        if key in seen_titles:
            kept = seen_titles[key]
            for topic in item["topics"]:
                if topic not in kept["topics"]:
                    kept["topics"].append(topic)
            continue
        seen_titles[key] = item
        out.append(item)
    return out


def _age_days(published, now):
    if not published:
        return WINDOW_DAYS
    try:
        day = date.fromisoformat(published)
    except ValueError:
        return WINDOW_DAYS
    return max(0, (now.date() - day).days)


def score_item(item, now):
    """Bounded 0..1 score: recency, citation weight, and how much of the topic text it matches."""
    age = _age_days(item.get("published"), now)
    recency = math.exp(-age / 14.0)

    citations = math.log1p(max(0, item.get("cited_by") or 0)) / math.log1p(50)
    citations = min(1.0, max(0.0, citations))

    matched = item.get("matched_terms") or []
    required = sum(len(t.get("require") or []) for t in TOPICS if t["id"] in item.get("topics", []))
    fit = min(1.0, len(matched) / required) if required else 0.0

    parts = {
        "recency": round(recency, 3),
        "citations": round(citations, 3),
        "topic_fit": round(fit, 3),
    }
    score = 0.45 * recency + 0.30 * citations + 0.25 * fit
    return round(score, 3), parts


def build_feed(raw_by_topic, previous_ids, now):
    items = []
    for topic_id, works in raw_by_topic.items():
        for raw in works:
            item = normalise_work(raw, topic_id)
            if item:
                items.append(item)

    items = dedupe(items)

    kept = []
    for item in items:
        matched = []
        topics = []
        for topic in TOPICS:
            if topic["id"] not in item["topics"]:
                continue
            if not matches_topic(item, topic):
                continue
            topics.append(topic["id"])
            for term in topic_terms_matched(item, topic):
                if term not in matched:
                    matched.append(term)
        if not topics:
            continue
        item["topics"] = topics
        item["matched_terms"] = matched[:6]
        kept.append(item)
    items = kept

    for item in items:
        item["score"], item["score_parts"] = score_item(item, now)
        item["is_new"] = item["id"] not in previous_ids
        item["age_days"] = _age_days(item.get("published"), now)

    items.sort(key=lambda i: (i["score"], i.get("published") or ""), reverse=True)
    return items


def build_digest(items, now):
    per_topic = []
    for topic in TOPICS:
        matching = [i for i in items if topic["id"] in i["topics"]]
        matching.sort(key=lambda i: i["score"], reverse=True)
        per_topic.append({
            "id": topic["id"],
            "label": topic["label"],
            "count": len(matching),
            "new_count": sum(1 for i in matching if i["is_new"]),
            "top": [{"id": i["id"], "title": i["title"], "score": i["score"]} for i in matching[:3]],
        })
    return {
        "generated_at": now.isoformat(timespec="seconds"),
        "totals": {
            "items": len(items),
            "new": sum(1 for i in items if i["is_new"]),
            "topics": len(TOPICS),
        },
        "per_topic": per_topic,
    }


def fetch_topic(topic, now, timeout=25, attempts=3):
    start = now.date().toordinal() - WINDOW_DAYS
    params = {
        "search": topic["query"],
        "filter": ",".join([
            f"from_publication_date:{date.fromordinal(start).isoformat()}",
            f"to_publication_date:{now.date().isoformat()}",
            f"concepts.id:{ML_CONCEPT}",
        ]),
        "sort": "publication_date:desc",
        "per-page": str(PER_TOPIC),
        "select": SELECT,
        "mailto": MAILTO,
    }
    url = f"{SOURCE_URL}?{urllib.parse.urlencode(params)}"
    last_error = None
    for attempt in range(attempts):
        try:
            request = urllib.request.Request(url, headers={"User-Agent": f"cairn/{PIPELINE_VERSION} ({MAILTO})"})
            with urllib.request.urlopen(request, timeout=timeout) as response:
                payload = json.loads(response.read().decode("utf-8"))
            return payload.get("results") or [], None
        except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, json.JSONDecodeError) as error:
            last_error = str(error)
            time.sleep(1.5 * (attempt + 1))
    return [], last_error


def write_json(path, payload):
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, ensure_ascii=False, sort_keys=False)
        handle.write("\n")


def load_json(path, fallback):
    try:
        with open(path, encoding="utf-8") as handle:
            return json.load(handle)
    except (OSError, json.JSONDecodeError):
        return fallback


def run(now=None, root=".", fetch=fetch_topic):
    now = now or datetime.now(timezone.utc)
    previous = load_json(os.path.join(root, "state", "seen.json"), {"ids": {}})
    previous_ids = set(previous.get("ids") or {})

    raw_by_topic, errors = {}, []
    for topic in TOPICS:
        works, error = fetch(topic, now)
        raw_by_topic[topic["id"]] = works
        if error:
            errors.append({"topic": topic["id"], "error": error})

    items = build_feed(raw_by_topic, previous_ids, now)

    seen = dict(previous.get("ids") or {})
    for item in items:
        seen.setdefault(item["id"], now.date().isoformat())

    meta = {
        "generated_at": now.isoformat(timespec="seconds"),
        "source": SOURCE,
        "source_url": SOURCE_URL,
        "window_days": WINDOW_DAYS,
        "pipeline_version": PIPELINE_VERSION,
        "counts": {"items": len(items), "new": sum(1 for i in items if i["is_new"])},
        "errors": errors,
    }
    topics = [{"id": t["id"], "label": t["label"], "query": t["query"],
               "count": sum(1 for i in items if t["id"] in i["topics"])} for t in TOPICS]

    write_json(os.path.join(root, "api", "v1", "meta.json"), meta)
    write_json(os.path.join(root, "api", "v1", "topics.json"), {"topics": topics})
    write_json(os.path.join(root, "api", "v1", "feed.json"), {"items": items})
    write_json(os.path.join(root, "api", "v1", "digest.json"), build_digest(items, now))
    write_json(os.path.join(root, "state", "seen.json"), {"ids": seen})
    return meta


def main(argv=None):
    root = (argv or sys.argv[1:] or ["."])[0]
    meta = run(root=root)
    print(json.dumps(meta["counts"]))
    if meta["errors"]:
        print("partial: " + "; ".join(f"{e['topic']}: {e['error']}" for e in meta["errors"]), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
