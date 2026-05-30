from ingestion.arxiv_client import ArxivClient
import json
import datetime

ARXIV_DOMAINS = [
    "cs.AI",
    "cs.LG",
    "cs.CV",
    "cs.CL",
    "stat.ML"
]



class PaperFetcher:
    def __init__(self, batch_size: int = 100):
        self.client = ArxivClient(batch_size)

    def fetch_papers(self):
      papers = []

      years = [2023, 2024, 2025, 2026]
      

      for year in years:
          start = f"{year}01010000"
          end   = f"{year}12312359"

          for domain in ARXIV_DOMAINS:
              count=0
              query = f"cat:{domain} AND submittedDate:[{start} TO {end}]"

              for result in self.client.search_papers(query):
                  if count >= 200:
                      break

                  paper = {
                      "arxiv_id": result.entry_id.split("/")[-1],
                      "title": result.title,
                      "abstract": result.summary,
                      "authors": [a.name for a in result.authors],
                      "categories": result.categories,
                      "primary_category": result.primary_category,
                      "published_date": result.published,
                      "updated_date": result.updated,
                      "pdf_url": result.pdf_url,
                      "raw_json": json.dumps(result._raw),
                      "ingested_at": datetime.datetime.utcnow()
                  }

                  papers.append(paper)
                  count += 1

      return papers