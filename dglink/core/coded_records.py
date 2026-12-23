"""
Add coded clinical records of patients to a graph.

A coded record is a statement about a patient with codes for its concept,
for example a FHIR Condition resource or a row of an OMOP CDM table.
add_coded_records adds records to a graph as edges from each patient's case
node to the concept of the record.
"""

import re
from collections import Counter
from typing import Callable, Iterable, NamedTuple

from .edges import EdgeSet
from .grounding import ground_entity
from .nodes import NodeSet

# Prefixes of codes that are concepts without grounding -> Biolink category
CONCEPT_PREFIXES = {
    "hp": "biolink:PhenotypicFeature",
    "mondo": "biolink:Disease",
    "rxnorm": "biolink:Drug",
}

# Semantic tag at the end of a SNOMED CT description, e.g. " (disorder)"
SNOMED_TAG = re.compile(r" \([a-z ]+\)$")

# Category of a concept -> (predicate, association) of the edge from a case.
# Other categories get biolink:associated_with and biolink:Association.
PREDICATES = {
    "biolink:PhenotypicFeature":
        ("biolink:has_phenotype",
         "biolink:CaseToPhenotypicFeatureAssociation"),
    "biolink:Disease":
        ("biolink:associated_with", "biolink:CaseToDiseaseAssociation"),
}


class CodedRecord(NamedTuple):
    """A coded statement about a patient."""

    patient: str
    # Type of the record in its source, e.g. a FHIR resource type
    resource_type: str
    resource_id: str
    # CURIEs of the codes of the record's concept
    codes: list
    text: str
    date: str
    status: str
    # CURIEs of the codes of the record's coded value, e.g. of a
    # measurement, and the value's text
    value_codes: list
    value_text: str


def ground_record(record: CodedRecord, grounder=None) -> tuple:
    """Return the concept of a record.

    The concept is the record's first code if its prefix is in
    CONCEPT_PREFIXES, else the grounding of the record's text with Gilda,
    without the semantic tag of a SNOMED CT description, else the first
    code, ungrounded.

    Parameters
    ----------
    record :
        A record with at least one code.
    grounder :
        Gilda grounder to use, by default Gilda's default grounder.

    Returns
    -------
    :
        The CURIE, name and Biolink category of the concept, the method of
        finding it (source_identifier, gilda, or an empty string if it did
        not ground) and the grounding score, empty if there is none. The
        category is None if the concept did not ground.
    """
    code = record.codes[0]
    prefix = code.split(":")[0]
    if prefix in CONCEPT_PREFIXES:
        return (code, record.text, CONCEPT_PREFIXES[prefix],
                "source_identifier", "")
    text = record.text
    if prefix == "snomedct":
        text = SNOMED_TAG.sub("", text)
    name, curie, _, category = ground_entity(text, grounder=grounder)
    if curie:
        return curie, name, category, "gilda", ""
    return code, record.text, None, "", ""


def add_coded_records(records: Iterable[CodedRecord], raw_types: dict,
                      file_id: str, subject_curie: Callable,
                      node_set: NodeSet, edge_set: EdgeSet,
                      ground: Callable = ground_record,
                      concept_attributes: dict | None = None,
                      edge_attributes: dict | None = None) -> Counter:
    """Add the records of a file to a graph.

    Each record is an edge from the patient's case node to the record's
    concept, with the file, the record's location (e.g. Condition/<id>), the
    text and the grounding method and score. Records with the raw_type
    condition also have their date as onset.

    Parameters
    ----------
    records :
        The records of the file. Records of other types than those in
        raw_types, and records without codes, are left out.
    raw_types :
        Record type -> (raw_type of its edges, categories its concepts can
        have). A concept of another category, e.g. a disease for a drug
        record, is replaced by the record's first code, ungrounded, with the
        first of the categories.
    file_id :
        Identifier of the file, stored on the edges and used in their ids.
    subject_curie :
        Function that returns the node id of a patient from its id in the
        records.
    node_set :
        Existing set of nodes to update.
    edge_set :
        Existing set of edges to update.
    ground :
        Function that returns the concept of a record as ground_record
        does, or None to leave the record out.
    concept_attributes :
        Further attributes of the concept nodes.
    edge_attributes :
        Further attributes of the edges.

    Returns
    -------
    :
        The number of records by raw_type and method, with "unmatched" for
        records that did not ground, whose concept was replaced, or that
        ground returned None for.
    """
    counts = Counter()
    for index, record in enumerate(records):
        if record.resource_type not in raw_types or not record.codes:
            continue
        raw_type, categories = raw_types[record.resource_type]
        concept = ground(record)
        if concept is None:
            counts[raw_type, "unmatched"] += 1
            continue
        curie, name, category, method, score = concept
        # Replace a concept of a category that does not fit the record
        if category not in categories:
            curie, name, category = record.codes[0], record.text, categories[0]
            method, score = "", ""
        counts[raw_type, method or "unmatched"] += 1
        predicate, association = PREDICATES.get(category,
                                                ("biolink:associated_with",
                                                 "biolink:Association"))
        case = subject_curie(record.patient)
        node_set.update_nodes({"curie:ID": case, ":LABEL": "biolink:Case",
                               "name": record.patient})
        node_set.update_nodes({"curie:ID": curie, ":LABEL": category,
                               "name": name,
                               "grounded:boolean": str(bool(method)).lower(),
                               **(concept_attributes or {})})
        # One edge per record. Edges are numbered by the record's position in
        # the file, since record ids can repeat.
        edge_set.update_edges({":START_ID": case, ":END_ID": curie,
                               ":TYPE": predicate, "raw_type": raw_type,
                               "category": association, "file_id": file_id,
                               "location": (f"{record.resource_type}/"
                                            f"{record.resource_id}"),
                               "raw_text": record.text, "method": method,
                               "score:float": score,
                               "onset": (record.date
                                         if raw_type == "condition" else ""),
                               **(edge_attributes or {})},
                              new_edge_id=f"{file_id}#{index}")
    return counts
