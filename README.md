<div align="center">

# Automated Archive Search: Semantic Term Search at Spark Scale

**A distributed NLP pipeline that represents every word in a text archive as a weighted vector and surfaces the terms most closely associated with any query**

![Python](https://img.shields.io/badge/Python-3-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-RDD%20API-E25A1C?logo=apachespark&logoColor=white)
![NLP](https://img.shields.io/badge/NLP-TF--IDF-555555)
![Context](https://img.shields.io/badge/built-2019-555555)

</div>

Keyword search finds exact matches; this finds associations. Give it a text archive and a query term, and it scores every other word by how closely its usage pattern matches, using TF-IDF weighting and cosine similarity computed as distributed Spark jobs. Across the King James Bible (100,223 lines, about 824,000 words), the closest match to "feared" is "divorce", then "eschewed" and "gods". Every step is a Spark map, reduce or combine job, so the same code scales from one book to a cluster. It was built test-first.

## At a glance
| | |
|---|---|
| **Problem** | Archives like reviews, surveys, news and historical records are too big to read, but you still need to know which words travel with a product, a person or an idea. |
| **Approach** | Treat each line as a document, weight every word with TF-IDF, and score every word against the search word with cosine similarity. Each stage is written as a classic MapReduce design pattern on Spark RDDs. |
| **Result** | The top 25 related words for any term, with scores. |
| **Stack** | Python, PySpark (RDD API), plumbum |
| **Context** | Built in spring 2019 for the Big Data seminar at Hunter College, taught by Professor Lei Xie. |

## How this repo was made
I built this in spring 2019 for the Big Data seminar at Hunter College, taught by Professor Lei Xie. The code and design are mine, including the sparse cosine-similarity redesign and the test-first approach. I updated this README from the original, which is available below, in collaboration with Claude.

## How it works
```mermaid
flowchart LR
    A["Text archive<br/>one line = one document"] --> B["Clean and count<br/>record-count pattern"]
    B --> C["Term frequency<br/>stripes pattern"]
    B --> D["Inverse document frequency<br/>numerical aggregation"]
    C --> E["TF x IDF<br/>join by word"]
    D --> E
    E --> F["Cosine similarity<br/>vs. the search word"]
    F --> G["Top k<br/>local top lists, then merge"]
```
1. **Clean and count.** Spark reads the file, lowercases it, strips punctuation and builds a word → {line: count} table with `map` and `combineByKey` (`convenience.py`).
2. **Term frequency.** Each count is divided by the length of its line. The line lengths are a small table, so they stay in memory on the driver (`tf_matrix.py`).
3. **Inverse document frequency.** Words that appear everywhere are weighted down on a log scale (`idf_matrix.py`).
4. **TF x IDF.** The two tables are joined by word, which gives each word a sparse vector across the archive's lines (`compute_semantic_similarity.py`).
5. **Score and rank.** Every word's vector is compared with the search word's by cosine similarity. Random partition keys build local top lists, which are merged and cut to the top k, so the full vocabulary is never sorted (`create_analysis.py`).

## Results
**"feared" across the King James Bible**
```bash
spark-submit create_analysis.py ../test/bible.txt retrievetop,25,feared
```

| Rank | Word | Score |
|---:|---|---:|
| 1 | feared (the search word) | 1.0000 |
| 2 | divorce | 0.1127 |
| 3 | eschewed | 0.0954 |
| 4 | gods | 0.0710 |
| 5 | newly | 0.0674 |
| 6 | above | 0.0605 |
| 7 | midwives | 0.0537 |
| 8 | behave | 0.0526 |
| 9 | obeyed | 0.0480 |
| 10 | presents | 0.0416 |

The full top 25 is in the original README below.

**Correctness checks.** `spark-submit test_analytics.py` checks the word-count table, the TF, IDF and TF x IDF matrices, and the similarity score against small test files with known answers.

## Where it helps
- **Customer reviews and surveys:** see which words travel with a product without reading every response.
- **Campaign and media analysis:** compare the terms that come up with a candidate or a message across social posts and news, for example "slimy" in one place and "hard-working" in another.
- **Research:** see the context around a person or an idea across a large historical archive.

## Quick start
Spark needs Java.
```bash
git clone https://github.com/Shane-Lester100/Automated-Archive-Search.git
cd Automated-Archive-Search
python -m venv venv && source venv/bin/activate
pip install -r requirements.txt
cd analysis
spark-submit create_analysis.py ../test/medium_file.txt help
spark-submit create_analysis.py ../test/medium_file.txt retrievetop,10,feelings
spark-submit test_analytics.py
```

| Command | What it does |
|---|---|
| `help` | Shows the menu. |
| `text` | Lists every searchable word in the file. |
| `retrievetop,<k>,<word>` | Returns the k words (1 to 25) most related to `<word>`, with scores. |

The full King James Bible example takes a few minutes on a laptop. [how_to_use.md](how_to_use.md) and [architecture.md](architecture.md) have the original detail, including a step-by-step walk-through of each MapReduce stage.

## Project structure
```text
Automated-Archive-Search/
├── analysis/
│   ├── create_analysis.py            # command line, scoring and top-k ranking
│   ├── convenience.py                # load, clean and count (word -> {line: count})
│   ├── tf_matrix.py                  # term frequency
│   ├── idf_matrix.py                 # inverse document frequency
│   ├── compute_semantic_similarity.py  # TF x IDF join and cosine similarity
│   └── test_analytics.py             # correctness checks on small files
├── test/                             # sample archives, from 16 lines up to the King James Bible
├── architecture.md                   # design walk-through, stage by stage
├── how_to_use.md                     # setup and commands
└── requirements.txt                  # 2019 versions
```

## Design decisions
- **Classic MapReduce patterns.** I wrote every stage as map, reduce or combine functions, so each maps onto a known pattern (record count, stripes, numerical aggregation, join, top k) and parallelizes without changes.
- **One line, one document.** That works the same way for a book, a file of reviews or a feed of posts.
- **Small tables in memory, big ones distributed.** Line lengths fit on the driver; the word-by-line matrix never has to.
- **Sparse similarity.** My first cosine-similarity version walked every possible index and broke on large files. I replaced it with one that touches only the lines where a word appears.
- **Test-first.** Each stage was checked against tiny files with known answers before it ran on real archives.

## What I'd do next
- Cache the TF-IDF results after the first run, so repeat searches come back instantly.
- Cut the per-line overhead. The Bible has fewer words than the 8,356-line `demo.txt` but 12 times as many lines, and it ran about 5 times slower in 2019.
- Refactor the naming and the repeated code.
- Add a simple interface for people who don't use the command line.

---
<sub>Built by <b>Shane Lester</b>, data analytics director building AI products for pricing, billing and data quality. <a href="https://www.linkedin.com/in/shane-l">LinkedIn</a> · <a href="https://github.com/Shane-Lester100">GitHub</a></sub>

<details>
<summary><b>Original README (2019)</b></summary>

# Automated Archive Search

Automated Archive Search is a natural language processing data pipeline to find and score the top k most similar terms to a search word by semantic similarity in a  collection of large text documents. It is excellent for searching massive archives at rapid speeds because of its use of PySpark's automated distributed processing and uses the web textual analytics algorithm "term frequency-inverse document frequency" for massive text processing.

Some uses where Automated Archive Search  could do the trick:

Automating the analysis of customer reviews:

- A company could use this application to see what words are typically associated with its products from large text surveys

- This could limit the need for companies to hire cheap labor to review surveys and automate tedious jobs

Voter analytics:

- A campaign manager could see common terms associated with their candidate to inform decision making

- For example, if the word slimy keeps popping up across social media but ‘hard-working’ pops up in certain newspapers, it might give insight to campaign managers on making decisions

- This could be done across social media data, news articles, and any raw text data to quickly and objectively see what words are associated with their candidate, political party, or message

Qualitative sentiment analysis: 

- A research professor can use this application to see the context of a word in a given set of documents. 
This could be used by a history professor wanting to know terms associated with a particular person of interest across multiple periods

## Example

Top 25 words similar to "feared" for a classic King James Bible

input:
```
spark-submit create_analysis.py ../test/bible.txt retrievetop,25,feared
```

output:
```
    1) Word `feared` has a score of 1.0
    2) Word `divorce` has a score of 0.11269939811535641
    3) Word `eschewed` has a score of 0.09536102917453235
    4) Word `gods` has a score of 0.07103067740999565
    5) Word `newly` has a score of 0.06743043039024002
    6) Word `above` has a score of 0.060488736700924
    7) Word `midwives` has a score of 0.053679567436164234
    8) Word `behave` has a score of 0.05262032953187906
    9) Word `obeyed` has a score of 0.04798671866923051
    10) Word `presents` has a score of 0.04160381689523638
    11) Word `they` has a score of 0.03741342330854565
    12) Word `napkin` has a score of 0.03739689731679032
    13) Word `greatly` has a score of 0.03568226945036983
    14) Word `130` has a score of 0.03213687080536157
    15) Word `forgiveness` has a score of 0.031510745503789045
    16) Word `regarded` has a score of 0.030010984847613643
    17) Word `killedst` has a score of 0.02965317326644465
    18) Word `perceived` has a score of 0.02791116990718123
    19) Word `romans` has a score of 0.02736019673776634
    20) Word `was` has a score of 0.027029877274198914
    21) Word `still` has a score of 0.026950575454853274
    22) Word `treacherous` has a score of 0.02596950546331977
    23) Word `alms` has a score of 0.024555450100066756
    24) Word `because` has a score of 0.024540874074099422
    25) Word `egyptian` has a score of 0.022543066142793004
```

## System architecture and how to use

Please review "architecture.md" to learn the libraries, frameworks, data structures, and algorithms in Automated Archive Search and "how_to_use.md" to understand how to set up and give commands to this application.

## Current State Of Project

All the core logic has been implemented. It is currently a command-line application. A lightweight interface would make this application much more accessible and would be fast and easy for a frontend developer to implement.

The last major update was in May 2019.


</details>
