"""
Read coded clinical records from local FHIR R4 files.

This module reads FHIR Bundle documents and bulk export NDJSON files, and
returns the coded conditions, medication requests and observations of each
patient as records with CURIEs for their codes. process_fhir adds the
conditions and medication requests of a file to a graph.
"""

import gzip
import json
from collections import Counter
from typing import Iterator

import bioregistry

from .coded_records import CodedRecord, add_coded_records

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

# Resource type -> (raw_type of its edges in a graph, categories its
# concepts can have, the first for a concept that does not ground)
RAW_TYPES = {
    "Condition": ("condition",
                  ("biolink:Disease", "biolink:PhenotypicFeature")),
    "MedicationRequest": ("medication",
                          ("biolink:Drug", "biolink:SmallMolecule")),
}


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
        A record for each coded resource of a type in CODED_RESOURCES. Its
        codes are CURIEs, or "system|code" for code systems that have no
        prefix in CODE_SYSTEM_PREFIXES.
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


def process_fhir(path: str, *args, **kwargs) -> Counter:
    """Add the conditions and medication requests of a FHIR file to a graph.

    Parameters
    ----------
    path :
        Local path of the FHIR file, as read by read_resources.
    *args, **kwargs :
        The arguments of add_coded_records after records and raw_types,
        starting with file_id.

    Returns
    -------
    :
        The number of records by raw_type and method, as returned by
        add_coded_records.
    """
    return add_coded_records(get_coded_records(read_resources(path)),
                             RAW_TYPES, *args, **kwargs)
