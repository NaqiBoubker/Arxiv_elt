from pydantic import BaseModel, HttpUrl, validator, ValidationError
from typing import List, Dict
from datetime import datetime

import logging
logger = logging.getLogger(__name__)


class PaperModel(BaseModel):
    arxiv_id: str
    title: str
    abstract: str
    authors: List[str]
    categories: List[str]
    primary_category: str
    published_date: datetime
    updated_date: datetime
    pdf_url: HttpUrl
    raw_json: str
    ingested_at: datetime

    # -------------------------
    # STRING VALIDATION
    # -------------------------
    @validator("arxiv_id", "title", "abstract", "primary_category")
    def must_be_non_empty(cls, v):
        if not v or not str(v).strip():
            raise ValueError("field must not be empty or whitespace")
        return v.strip()

    # -------------------------
    # LIST VALIDATION
    # -------------------------
    @validator("authors", "categories")
    def must_be_non_empty_list(cls, v):
        if not v or len(v) == 0:
            raise ValueError("list must contain at least one element")
        return v

    # -------------------------
    # SAFE OUTPUT FOR CASSANDRA
    # -------------------------
    def to_insert_dict(self) -> dict:
        data = self.dict()
        data["pdf_url"] = str(self.pdf_url)
        return data


# -------------------------
# VALIDATION PIPELINE
# -------------------------
def validate_paper(papers: List[Dict]) -> List[dict]:
    valid_papers = []

    for paper in papers:
        try:
            validated = PaperModel(**paper)
            valid_papers.append(validated.to_insert_dict())
        except ValidationError as e:
            logger.warning(f"Invalid paper skipped: {e}")

    return valid_papers