# Automated Archive Search

Find the words most related to any search term across a large text archive, at Spark scale.

Automated Archive Search is a PySpark pipeline that weights terms with TF-IDF and returns the top matches for a search word. It shows what language clusters around a product, a person or an idea without anyone reading the whole archive.

## Where it helps
- **Customer reviews:** which words cluster around a product
- **Campaign and voter analytics:** which terms come up with a candidate
- **Any large archive** where manual reading doesn't scale

## Example
```bash
spark-submit create_analysis.py ../test/medium_file.txt retrievetop,10,feelings
```

This returns the 10 terms most related to "feelings," each with a score. Ask for anywhere from 1 to 25.

## How it works
1. Spark loads and tokenizes the documents in parallel.
2. TF-IDF weights each term by how distinctive it is in the collection.
3. Each term is scored against the search word, and the top k are returned.

## Built test-first
The pipeline was built with test-driven development. Running `spark-submit test_analytics.py` from `analysis/` checks the computations against small files with known answers.

## Setup
```bash
python -m venv venv && source venv/bin/activate
pip install -r requirements.txt
cd analysis
spark-submit create_analysis.py ../test/medium_file.txt help
```

More detail is in [architecture.md](architecture.md) and [how_to_use.md](how_to_use.md).
