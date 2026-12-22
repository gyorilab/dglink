"""
Read coded clinical records from local FHIR R4 files.

This module reads FHIR Bundle documents and bulk export NDJSON files, and
returns the coded conditions, medication requests and observations of each
patient as records with CURIEs for their codes. process_fhir adds the
conditions and medication requests of a file to a graph as edges from each
patient's case node to the concept of the record.
"""

import gzip
import json
import re
from collections import Counter
from typing import Callable, Iterator, NamedTuple

import bioregistry

from .edges import EdgeSet
from .grounding import ground_entity
from .nodes import NodeSet

# Prefixes of the FHIR code system URIs of standard terminologies
CODE_SYSTEM_PREFIXES = {
    "http://snomed.info/sct": "snomedct",
    "http://loinc.org": "loinc",
    "http://www.nlm.nih.gov/research/umls/rxnorm": "rxnorm",
    "http://hl7.org/fhir/sid/icd-10-cm": "icd10cm",
    "http://hl7.org/fhir/sid/icd-10": "icd10",
    "http://hl7.org/fhir/sid/cvx": "cvx",
    "http://hl7.org/fhir/sid/ndc": "ndc",
    "http://human-phenotype-ontology.org": "hp",
}

# Resource type -> (element with the code, elements with the date in order
# of preference, element with the status)
CODED_RESOURCES = {
    "Condition": ("code", ("onsetDateTime", "onsetPeriod", "recordedDate"),
                  "verificationStatus"),
    "MedicationRequest": ("medicationCodeableConcept", ("authoredOn",),
                          "status"),
    "Observation": ("code", ("effectiveDateTime", "effectivePeriod",
                             "effectiveInstant"), "status"),
}

# Resource type -> (raw_type of its edges in a graph, category of a concept
# that does not ground)
RAW_TYPES = {
    "Condition": ("condition", "biolink:Disease"),
    "MedicationRequest": ("medication", "biolink:Drug"),
}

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
    """A coded statement about a patient in a FHIR resource."""

    patient: str
    resource_type: str
    resource_id: str
    # CURIEs of the codings, or "system|code" for code systems that have no
    # prefix in CODE_SYSTEM_PREFIXES
    codes: list
    text: str
    date: str
    status: str
    # CURIEs of the codings of an Observation's coded value, as in codes,
    # and the value's text
    value_codes: list
    value_text: str


def read_resources(path: str) -> list:
    """Return the resources in a FHIR Bundle JSON or NDJSON file.

    Parameters
    ----------
    path :
        Local path of a JSON file with a Bundle or a single resource, or of
        an NDJSON file with one resource per line. Files ending in .gz are
        read as gzip-compressed.

    Returns
    -------
    :
        The resources of the file, as dicts.
    """
    opener = gzip.open if path.endswith(".gz") else open
    with opener(path, "rt") as fh:
        if path.removesuffix(".gz").endswith(".ndjson"):
            return [json.loads(line) for line in fh if line.strip()]
        data = json.load(fh)
    if data.get("resourceType") == "Bundle":
        return [entry["resource"] for entry in data.get("entry", [])]
    return [data]


def _reference_id(reference: dict) -> str:
    """Return the id in a reference such as Patient/X or urn:uuid:X."""
    return reference.get("reference", "").split("/")[-1].split(":")[-1]


def _code(coding: dict) -> str:
    prefix = CODE_SYSTEM_PREFIXES.get(coding.get("system"))
    if prefix:
        # Removes a redundant prefix, e.g. HP: in HP:0000316
        code = bioregistry.standardize_identifier(prefix, coding["code"])
        return f"{prefix}:{code}"
    return f"{coding.get('system')}|{coding['code']}"


def _date(resource: dict, elements: tuple) -> str:
    """Return the value of the first of the elements that a resource has."""
    for element in elements:
        date = resource.get(element)
        # Use the start of a Period
        if isinstance(date, dict):
            date = date.get("start")
        if date:
            return date
    return ""


def get_coded_records(resources: list) -> Iterator[CodedRecord]:
    """Yield the coded conditions, medication requests and observations.

    A medication request that refers to a Medication resource takes its code
    from that resource, which has to be among the given resources.

    Parameters
    ----------
    resources :
        FHIR resources, for example all resources of a patient's Bundle or
        of a bulk export.

    Yields
    ------
    CodedRecord
        A record for each coded resource of a type in CODED_RESOURCES.
    """
    medications = {r["id"]: r for r in resources
                   if r["resourceType"] == "Medication"}
    for resource in resources:
        elements = CODED_RESOURCES.get(resource["resourceType"])
        if not elements:
            continue
        code_element, date_elements, status_element = elements
        concept = resource.get(code_element)
        if concept is None and "medicationReference" in resource:
            medication = medications.get(
                _reference_id(resource["medicationReference"]), {})
            concept = medication.get("code")
        if not concept:
            continue
        codings = concept.get("coding", [])
        displays = [c["display"] for c in codings if "display" in c]
        value = resource.get("valueCodeableConcept", {})
        value_codings = value.get("coding", [])
        value_displays = [c["display"] for c in value_codings
                          if "display" in c]
        status = resource.get(status_element, "")
        # Some statuses, e.g. of a Condition, are CodeableConcepts
        if isinstance(status, dict):
            status = status.get("coding", [{}])[0].get("code", "")
        yield CodedRecord(patient=_reference_id(resource.get("subject", {})),
                          resource_type=resource["resourceType"],
                          resource_id=resource["id"],
                          codes=[_code(c) for c in codings if "code" in c],
                          text=concept.get("text") or next(iter(displays), ""),
                          date=_date(resource, date_elements),
                          status=status,
                          value_codes=[_code(c) for c in value_codings
                                       if "code" in c],
                          value_text=(value.get("text")
                                      or next(iter(value_displays), "")))


def ground_record(record: CodedRecord, grounder=None) -> tuple:
    """Return the concept of a condition or medication request record.

    The concept is the record's first code if its prefix is in
    CONCEPT_PREFIXES, else the grounding of the record's text with Gilda,
    without the semantic tag of a SNOMED CT description, else the first
    code, ungrounded.

    Parameters
    ----------
    record :
        A record of a resource type in RAW_TYPES, with at least one code.
    grounder :
        Gilda grounder to use, by default Gilda's default grounder.

    Returns
    -------
    :
        The CURIE, name and Biolink category of the concept, the method of
        finding it (source_identifier, gilda, or an empty string if it did
        not ground) and the grounding score, empty if there is none.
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
    return code, record.text, RAW_TYPES[record.resource_type][1], "", ""


def process_fhir(path: str, file_id: str, subject_curie: Callable,
                 node_set: NodeSet, edge_set: EdgeSet,
                 ground: Callable = ground_record,
                 concept_attributes: dict | None = None,
                 edge_attributes: dict | None = None) -> Counter:
    """Add the conditions and medication requests of a FHIR file to a graph.

    Each record is an edge from the patient's case node to the record's
    concept, with the file, the resource (e.g. Condition/<id>), the text and
    the grounding method and score. Conditions also have their date as
    onset.

    Parameters
    ----------
    path :
        Local path of the FHIR file, as read by read_resources.
    file_id :
        Identifier of the file, stored on the edges and used in their ids.
    subject_curie :
        Function that returns the node id of a patient from its FHIR id.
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
        records that did not ground or that ground returned None for.
    """
    counts = Counter()
    for record in get_coded_records(read_resources(path)):
        if record.resource_type not in RAW_TYPES or not record.codes:
            continue
        raw_type = RAW_TYPES[record.resource_type][0]
        concept = ground(record)
        counts[raw_type, (concept[3] if concept else "") or "unmatched"] += 1
        if concept is None:
            continue
        curie, name, category, method, score = concept
        predicate, association = PREDICATES.get(
            category, ("biolink:associated_with", "biolink:Association"))
        case = subject_curie(record.patient)
        node_set.update_nodes({"curie:ID": case, ":LABEL": "biolink:Case",
                               "name": record.patient})
        node_set.update_nodes({"curie:ID": curie, ":LABEL": category,
                               "name": name,
                               "grounded:boolean": str(bool(method)).lower(),
                               **(concept_attributes or {})})
        # One edge per resource, so edges between the same case and concept
        # are kept apart by their file and resource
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
                              new_edge_id=f"{file_id}#{record.resource_id}")
    return counts
