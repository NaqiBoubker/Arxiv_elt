import arxiv

class ArxivClient:
    def __init__(self, batch_size: int = 100):
        
        self.batch_size = batch_size

    def search_papers(self ,query):
        search= arxiv.Search(
            query=query,
            max_results=self.batch_size,
            sort_by=arxiv.SortCriterion.SubmittedDate
        )
        return search.results()



