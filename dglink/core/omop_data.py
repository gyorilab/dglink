"""
Read coded clinical records from local OMOP CDM tables.

This module reads OMOP CDM tables stored as one CSV or Parquet file per
table, and returns the coded conditions, drug exposures, measurements and
observations of each person as records with CURIEs for their concepts.
process_omop adds the conditions and drug exposures to a graph.
"""

import os
from collections import Counter
from typing import Iterator

import bioregistry
import pandas as pd

from .coded_records import CodedRecord, add_coded_records

# Table -> (column with the concept, column with the date)
CODED_TABLES = {
    "condition_occurrence": ("condition_concept_id", "condition_start_date"),
    "drug_exposure": ("drug_concept_id", "drug_exposure_start_date"),
    "measurement": ("measurement_concept_id", "measurement_date"),
    "observation": ("observation_concept_id", "observation_date"),
}

# Table -> (raw_type of its edges in a graph, categories its concepts can
# have, the first for a concept that does not ground)
RAW_TYPES = {
    "condition_occurrence": ("condition",
                             ("biolink:Disease", "biolink:PhenotypicFeature")),
    "drug_exposure": ("medication", ("biolink:Drug", "biolink:SmallMolecule")),
}

# Tables that read_tables reads
TABLES = set(CODED_TABLES) | {"concept", "person"}


def read_tables(directory: str) -> dict:
    """Return the OMOP CDM tables in TABLES in a directory, as strings.

    Parameters
    ----------
    directory :
        Local directory with files named after their table, e.g.
        condition_occurrence.csv or concept.parquet. Files of other tables
        are not read.

    Returns
    -------
    :
        DataFrames by table name, with missing values as empty strings.
    """
    tables = {}
    for name in os.listdir(directory):
        table, ext = os.path.splitext(name)
        if table not in TABLES:
            continue
        path = os.path.join(directory, name)
        if ext == ".parquet":
            df = pd.read_parquet(path)
        elif ext == ".csv":
            df = pd.read_csv(path, dtype=str, keep_default_na=False)
        else:
            continue
        tables[table] = df.convert_dtypes().astype("string").fillna("")
    return tables


def _concept_codes(concepts: pd.DataFrame) -> dict:
    """Return the CURIEs of each concept id, its code first if it has one."""
    codes = {}
    for c in concepts.itertuples():
        prefix = bioregistry.normalize_prefix(c.vocabulary_id)
        curies = [f"omop:{c.concept_id}"]
        if prefix:
            code = bioregistry.standardize_identifier(prefix, c.concept_code)
            curies.insert(0, f"{prefix}:{code}")
        codes[c.concept_id] = curies
    return codes


def get_coded_records(tables: dict) -> Iterator[CodedRecord]:
    """Yield the coded records of the tables in CODED_TABLES.

    Parameters
    ----------
    tables :
        OMOP CDM tables by name, as returned by read_tables. Concepts are
        looked up in the concept table, and persons' ids in their source
        data in the person table, if they are among them.

    Yields
    ------
    CodedRecord
        A record for each row of a table in CODED_TABLES. Its codes are the
        CURIE of the concept's code in its vocabulary, if the vocabulary has
        a Bioregistry prefix, and the omop CURIE of the concept id. Concept
        id 0, which means no matching concept, gives no codes, and the
        source value as text. Its patient is the person_source_value of the
        person, or the person_id if there is none.
    """
    concepts = tables.get("concept")
    if concepts is not None:
        # Only the concepts that the coded tables use
        used = set()
        for table, (concept_column, _) in CODED_TABLES.items():
            if table in tables:
                used.update(tables[table][concept_column])
                used.update(tables[table].get("value_as_concept_id", []))
        concepts = concepts[concepts.concept_id.isin(used)]
    person = tables.get("person")
    patients = {} if person is None else dict(zip(person.person_id,
                                                  person.person_source_value))
    codes = {} if concepts is None else _concept_codes(concepts)
    names = {} if concepts is None else dict(zip(concepts.concept_id,
                                                 concepts.concept_name))
    # Concept id 0 means no matching concept
    codes["0"] = codes[""] = []
    names["0"] = names[""] = ""
    for table, (concept_column, date_column) in CODED_TABLES.items():
        if table not in tables:
            continue
        source_column = concept_column.replace("concept_id", "source_value")
        for row in tables[table].to_dict("records"):
            concept = row[concept_column]
            value = row.get("value_as_concept_id", "")
            person_id = row["person_id"]
            yield CodedRecord(patient=patients.get(person_id) or person_id,
                              resource_type=table,
                              resource_id=row[f"{table}_id"],
                              codes=codes.get(concept, [f"omop:{concept}"]),
                              text=(names.get(concept)
                                    or row.get(source_column, "")),
                              date=row[date_column],
                              status="",
                              value_codes=codes.get(value, [f"omop:{value}"]),
                              value_text=names.get(value, ""))


def process_omop(tables: dict, *args, **kwargs) -> Counter:
    """Add the conditions and drug exposures of OMOP CDM tables to a graph.

    Parameters
    ----------
    tables :
        OMOP CDM tables by name, as returned by read_tables.
    *args, **kwargs :
        The arguments of add_coded_records after records and raw_types,
        starting with file_id, which identifies the tables as a whole.

    Returns
    -------
    :
        The number of records by raw_type and method, as returned by
        add_coded_records.
    """
    return add_coded_records(get_coded_records(tables), RAW_TYPES,
                             *args, **kwargs)
