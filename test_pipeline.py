"""Tests for the Cairn pipeline. No network: every fetch is faked."""

import json
import os
import tempfile
import unittest
from datetime import datetime, timedelta, timezone

import pipeline


def work(work_id, title, days_ago=1, cited=0, abstract_words=None, topic_hint="retrieval augmented generation"):
    now = datetime(2026, 12, 16, tzinfo=timezone.utc)
    published = (now - timedelta(days=days_ago)).date().isoformat()
    index = None
    if abstract_words:
        index = {}
        for position, word in enumerate(abstract_words):
            index.setdefault(word, []).append(position)
    return {
        "id": f"https://openalex.org/{work_id}",
        "doi": f"https://doi.org/10.1/{work_id}",
        "display_name": title,
        "publication_date": published,
        "cited_by_count": cited,
        "type": "article",
        "authorships": [{"author": {"display_name": "A. Researcher"}}, {"author": {"display_name": "B. Writer"}}],
        "primary_location": {"source": {"display_name": "Journal of Tests"}},
        "concepts": [{"display_name": "Retrieval"}, {"display_name": "Language model"}],
        "abstract_inverted_index": index,
    }


class AbstractTests(unittest.TestCase):
    def test_rebuilds_in_position_order(self):
        index = {"retrieval": [0], "augmented": [1], "generation": [2], "works": [3]}
        self.assertEqual(pipeline.abstract_from_inverted_index(index), "retrieval augmented generation works")

    def test_handles_gaps_and_missing(self):
        self.assertEqual(pipeline.abstract_from_inverted_index({"a": [0], "b": [2]}), "a b")
        self.assertEqual(pipeline.abstract_from_inverted_index(None), "")
        self.assertEqual(pipeline.abstract_from_inverted_index({}), "")


class NormaliseTests(unittest.TestCase):
    def test_maps_a_full_record(self):
        item = pipeline.normalise_work(work("W1", "A paper", abstract_words=["hello", "world"]), "rag")
        self.assertEqual(item["id"], "W1")
        self.assertEqual(item["title"], "A paper")
        self.assertEqual(item["abstract"], "hello world")
        self.assertEqual(item["authors"], ["A. Researcher", "B. Writer"])
        self.assertEqual(item["author_count"], 2)
        self.assertEqual(item["venue"], "Journal of Tests")
        self.assertEqual(item["topics"], ["rag"])
        self.assertEqual(item["url"], "https://doi.org/10.1/W1")
        self.assertIn("Retrieval", item["concepts"])

    def test_drops_a_record_without_a_title(self):
        raw = work("W2", "")
        self.assertIsNone(pipeline.normalise_work(raw, "rag"))

    def test_survives_missing_optional_fields(self):
        raw = {"id": "https://openalex.org/W3", "display_name": "Bare record"}
        item = pipeline.normalise_work(raw, "rag")
        self.assertEqual(item["abstract"], "")
        self.assertEqual(item["authors"], [])
        self.assertIsNone(item["venue"])
        self.assertEqual(item["cited_by"], 0)


class DedupeTests(unittest.TestCase):
    def test_same_id_twice_merges_topics(self):
        a = pipeline.normalise_work(work("W1", "Same paper"), "rag")
        b = pipeline.normalise_work(work("W1", "Same paper"), "evaluation")
        out = pipeline.dedupe([a, b])
        self.assertEqual(len(out), 1)
        self.assertEqual(sorted(out[0]["topics"]), ["evaluation", "rag"])

    def test_near_identical_titles_collapse(self):
        a = pipeline.normalise_work(work("W1", "Retrieval, Augmented: Generation."), "rag")
        b = pipeline.normalise_work(work("W2", "retrieval augmented generation"), "rag")
        self.assertEqual(len(pipeline.dedupe([a, b])), 1)


class ScoreTests(unittest.TestCase):
    now = datetime(2026, 12, 16, tzinfo=timezone.utc)

    def test_bounded_and_parts_present(self):
        item = pipeline.normalise_work(work("W1", "retrieval augmented generation", abstract_words=["retrieval", "augmented", "generation"]), "rag")
        score, parts = pipeline.score_item(item, self.now)
        self.assertGreaterEqual(score, 0.0)
        self.assertLessEqual(score, 1.0)
        self.assertEqual(set(parts), {"recency", "citations", "topic_fit"})

    def test_recency_beats_an_older_identical_paper(self):
        fresh = pipeline.normalise_work(work("W1", "retrieval augmented generation", days_ago=0), "rag")
        stale = pipeline.normalise_work(work("W2", "retrieval augmented generation", days_ago=20), "rag")
        self.assertGreater(pipeline.score_item(fresh, self.now)[0], pipeline.score_item(stale, self.now)[0])

    def test_more_citations_score_higher(self):
        few = pipeline.normalise_work(work("W1", "retrieval augmented generation", cited=1), "rag")
        many = pipeline.normalise_work(work("W2", "retrieval augmented generation", cited=40), "rag")
        self.assertGreater(pipeline.score_item(many, self.now)[0], pipeline.score_item(few, self.now)[0])


def title_for(topic_id):
    return {
        "rag": "Retrieval augmented generation for tables",
        "tokenisation": "Subword tokenization for low-resource languages",
        "calibration": "Calibration of a language model under shift",
        "evaluation": "A benchmark for a language model",
    }[topic_id]


class GateTests(unittest.TestCase):
    def test_all_groups_must_match(self):
        item = pipeline.normalise_work(work("W1", "Retrieval augmented generation for tables"), "rag")
        rag = next(t for t in pipeline.TOPICS if t["id"] == "rag")
        self.assertTrue(pipeline.matches_topic(item, rag))

    def test_missing_one_group_fails(self):
        item = pipeline.normalise_work(work("W1", "Retrieval for tables"), "rag")
        rag = next(t for t in pipeline.TOPICS if t["id"] == "rag")
        self.assertFalse(pipeline.matches_topic(item, rag))

    def test_off_topic_paper_is_dropped_from_the_feed(self):
        raw = {"rag": [work("W1", "Retrieval augmented generation for tables"),
                       work("W2", "Legal enforcement of digital activism")]}
        items = pipeline.build_feed(raw, set(), datetime(2026, 12, 16, tzinfo=timezone.utc))
        self.assertEqual([i["id"] for i in items], ["W1"])

    def test_matched_terms_are_recorded_for_the_ui(self):
        raw = {"rag": [work("W1", "Retrieval augmented generation for tables")]}
        items = pipeline.build_feed(raw, set(), datetime(2026, 12, 16, tzinfo=timezone.utc))
        self.assertEqual(sorted(items[0]["matched_terms"]), ["augmented", "generation", "retrieval"])


class FeedTests(unittest.TestCase):
    now = datetime(2026, 12, 16, tzinfo=timezone.utc)

    def test_sorted_and_marks_new(self):
        raw = {"rag": [work("W1", title_for("rag")), work("W2", title_for("rag") + " at scale", days_ago=9)]}
        items = pipeline.build_feed(raw, {"W2"}, self.now)
        self.assertEqual(len(items), 2)
        self.assertEqual(items[0]["score"] >= items[1]["score"], True)
        by_id = {i["id"]: i for i in items}
        self.assertTrue(by_id["W1"]["is_new"])
        self.assertFalse(by_id["W2"]["is_new"])

    def test_digest_counts_per_topic(self):
        raw = {"rag": [work("W1", title_for("rag"))], "evaluation": [work("W2", title_for("evaluation"))]}
        items = pipeline.build_feed(raw, set(), self.now)
        digest = pipeline.build_digest(items, self.now)
        self.assertEqual(digest["totals"]["items"], 2)
        counts = {t["id"]: t["count"] for t in digest["per_topic"]}
        self.assertEqual(counts["rag"], 1)
        self.assertEqual(counts["evaluation"], 1)


class RunTests(unittest.TestCase):
    def test_writes_every_documented_file(self):
        now = datetime(2026, 12, 16, tzinfo=timezone.utc)

        def fake_fetch(topic, now_, timeout=25, attempts=3):
            return [work("W" + topic["id"], title_for(topic["id"]))], None

        with tempfile.TemporaryDirectory() as root:
            meta = pipeline.run(now=now, root=root, fetch=fake_fetch)
            for name in ("meta.json", "topics.json", "feed.json", "digest.json"):
                path = os.path.join(root, "api", "v1", name)
                self.assertTrue(os.path.exists(path), name)
                with open(path, encoding="utf-8") as handle:
                    json.load(handle)
            with open(os.path.join(root, "api", "v1", "feed.json"), encoding="utf-8") as handle:
                feed = json.load(handle)
            self.assertEqual(len(feed["items"]), len(pipeline.TOPICS))
            self.assertEqual(meta["counts"]["items"], len(pipeline.TOPICS))
            self.assertEqual(meta["errors"], [])
            self.assertTrue(os.path.exists(os.path.join(root, "state", "seen.json")))

    def test_a_failing_topic_is_reported_not_fatal(self):
        now = datetime(2026, 12, 16, tzinfo=timezone.utc)

        def fake_fetch(topic, now_, timeout=25, attempts=3):
            if topic["id"] == "rag":
                return [], "HTTP 503"
            return [work("W" + topic["id"], title_for(topic["id"]) + f" ({topic['id']})")], None

        with tempfile.TemporaryDirectory() as root:
            meta = pipeline.run(now=now, root=root, fetch=fake_fetch)
            self.assertEqual(len(meta["errors"]), 1)
            self.assertEqual(meta["errors"][0]["topic"], "rag")
            self.assertEqual(meta["counts"]["items"], len(pipeline.TOPICS) - 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
