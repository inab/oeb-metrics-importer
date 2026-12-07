"""Saving publications: match by a shared identifier, never by an empty one."""

import mongomock
import pytest

from utils import add_metadata_to_publication, push_publication


@pytest.fixture
def collection():
    return mongomock.MongoClient().db.publications


def save(collection, doi=None, pmid=None, pmcid=None, title="t"):
    entry = {"data": {"title": title}, "@data_source": "opeb_metrics",
             "@doi": doi, "@pmid": pmid, "@pmcid": pmcid}
    push_publication(add_metadata_to_publication(doi, pmid, pmcid, entry, collection), collection)


def test_publication_with_empty_ids_does_not_overwrite_unrelated_ones(collection):
    save(collection, doi="10.1/a", title="A")          # no pmid, no pmcid
    save(collection, doi="10.1/b", title="B")          # also no pmid, no pmcid

    titles = sorted(d["data"]["title"] for d in collection.find())
    assert titles == ["A", "B"]


def test_same_publication_is_updated_once_keeping_creation_and_ids(collection):
    save(collection, doi="10.1/a", pmid="123", title="old")
    created = collection.find_one()["@created_at"]

    save(collection, pmid="123", pmcid="PMC9", title="new")  # same paper, no DOI this time

    docs = list(collection.find())
    assert len(docs) == 1
    doc = docs[0]
    assert doc["data"]["title"] == "new"
    assert doc["@created_at"] == created
    assert (doc["@doi"], doc["@pmid"], doc["@pmcid"]) == ("10.1/a", "123", "PMC9")


def test_publication_without_any_id_is_skipped(collection):
    save(collection, title="nothing")
    assert collection.count_documents({}) == 0
