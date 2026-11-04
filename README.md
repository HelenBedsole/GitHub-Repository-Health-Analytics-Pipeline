# Open Source Package Health: GitHub Data Pipeline

## Project Overview

This project evaluates the health of three open-source Python repositories using GitHub activity from January 1, 2024, to the present:

- `numpy/numpy`
- `networkx/networkx`
- `statsmodels/statsmodels`

The goal is to compare repository health by looking beyond overall activity and focusing on the contributor experience. Rather than assuming that more commits or more contributors automatically indicate a healthier project, I examine how effectively contributions are integrated, how quickly contributors receive feedback, and whether pull requests remain inactive for extended periods.

To accomplish this, I built a data pipeline using GitHub's REST and GraphQL APIs, Prefect, DuckDB, and dbt. The pipeline extracts repository activity, stores and transforms the data, validates the results, and calculates a composite health score for comparing the three repositories.

## Setup and Running the Pipeline

### Requirements

The project uses:

- Python 3.12
- Prefect for workflow orchestration
- GitHub REST and GraphQL APIs for data extraction
- DuckDB for storing and querying data
- dbt with the DuckDB adapter for transformations and testing
- Matplotlib for visualizations
- HTTPX for API requests
- python-dotenv for environment variables

Install the project dependencies:

```bash
pip install -r requirements.txt
```

Create a `.env` file in the project directory containing a GitHub personal access token:

```env
GITHUB_TOKEN=your_github_token
```

The token is used to authenticate GitHub API requests and should not be committed to the repository.

### Running the Pipeline

Run the full pipeline:

```bash
python main.py
```

Run the optional REST versus GraphQL comparison:

```bash
python main.py --compare
```

Start the monthly Prefect deployment:

```bash
python main.py --serve
```

The deployment is scheduled for the 28th of each month. Additional deployment instructions and execution evidence are documented in `DEPLOYMENTS.md`.

The DuckDB database can also be inspected directly using:

```bash
~/.duckdb/cli/latest/duckdb packages.duckdb
```

## Pipeline Architecture

The project uses a single Prefect flow to coordinate six main stages:

1. **Extraction:** Fetch GitHub activity and save API responses as JSON files.
2. **Loading:** Load individual records into DuckDB and update incremental loading state.
3. **Transformations:** Run dbt models and tests to prepare the data for analysis.
4. **Validation:** Check data completeness, identify outliers, and calculate descriptive statistics.
5. **Health Modeling:** Normalize selected metrics and calculate repository health scores.
6. **Visualization:** Generate plots comparing repository health across multiple dimensions.

Each stage depends on the previous stage completing successfully. If a task raises an exception, the flow fails rather than continuing with potentially incomplete data.

Prefect provides task-level execution logs and flow monitoring. The project also writes task-specific log files to the `logs/` directory.

## Task 1: GitHub Data Extraction

The pipeline extracts four types of GitHub activity for each repository:

| Endpoint | Data collected |
|---|---|
| Commits | Repository commit activity |
| Pull requests | Open, closed, and merged pull requests |
| PR reviews | Reviews associated with selected pull requests |
| Releases | Published repository releases |

The REST API is used to fetch commits and releases, while GraphQL is used to retrieve pull requests and their reviews.

I chose to use GraphQL for pull requests and reviews because it allows related information to be retrieved together, reducing the need to make a separate REST request for every pull request.

### Pagination and Raw Data Storage

The pipeline follows REST pagination links and GraphQL cursors to retrieve multiple pages of results. API responses are saved as JSON files under `data/raw/`, organized by repository and endpoint.

For example:

```text
data/raw/
    numpy__numpy/
        commits/
            page_0001.json
        pulls/
            page_0001.json
        reviews/
            pr_123_page_0001.json
        releases/
            page_0001.json
```

Each saved file includes metadata such as the repository, endpoint, request URL, page number, extraction timestamp, and response data. GraphQL files also store the next cursor when applicable.

### Rate Limits and Concurrent Requests

GitHub limits the number of API requests that can be made within a given period. To account for this, the pipeline checks rate-limit information, spaces out requests, and waits when a limit is reached or nearly exhausted.

The pipeline also uses `ThreadPoolExecutor` to fetch data from the three repositories concurrently. This allows independent requests to run without waiting for one repository to finish before starting another.

### Resumability and Incremental Extraction

The pipeline uses the `data/raw/_LOADED` marker and DuckDB's `_load_state` table to determine how to handle subsequent runs.

If `_LOADED` does not exist, the pipeline treats the extraction as incomplete and attempts to resume using previously saved JSON pages.

If `_LOADED` exists, the previous raw data has already been loaded into DuckDB. The pipeline starts a new extraction and uses saved timestamps from `_load_state` to retrieve recent activity.

This approach avoids repeating the entire extraction every time the pipeline runs.

**Resumability Evidence**

I tested resumability using a separate copy of the project containing previously saved NumPy JSON files without the `_LOADED` marker. When I ran the extraction task again, the pipeline recognized the existing pages and skipped them rather than downloading them again.

```text
No completed load marker found. Resuming extraction.
Already saved, skipping: data/raw/numpy__numpy/commits/page_0001.json
Already saved, skipping: data/raw/numpy__numpy/releases/page_0001.json
Already saved, skipping: data/raw/numpy__numpy/releases/page_0002.json
Already saved GraphQL pulls page 1: numpy/numpy
Finished in state Completed()
```

This test confirmed that the extraction task can recognize and reuse previously saved REST and GraphQL pages. Since the test used a completed set of incremental pages, it demonstrates saved-page reuse rather than recovery from an interruption during the original historical extraction.

## Task 2: Loading Data into DuckDB

After extraction, the pipeline reads the saved JSON files and loads their records into `packages.duckdb`.

The database contains four raw tables:

| Table | Unique record identifier |
|---|---|
| `raw_commits` | Commit SHA |
| `raw_pull_requests` | Pull request number |
| `raw_pr_reviews` | Review ID |
| `raw_releases` | Release ID |

Each table stores one row per record rather than one row per API response page. Records include the repository, identifier, timestamp, source file, extraction timestamp, and JSON payload.

The pipeline uses the combination of repository and record identifier as the primary key. `INSERT OR REPLACE` prevents repeated loads from creating duplicate records.

The `_load_state` table tracks the latest timestamp loaded for each repository and endpoint. Once loading finishes, the pipeline creates the `_LOADED` marker.

### Incremental Loading Results

In the successful incremental run on November 4, 2026, the pipeline made 12 API requests.

The database contained the following records after loading:

| Raw table | Total records |
|---|---:|
| `raw_commits` | 11,975 |
| `raw_pull_requests` | 8,470 |
| `raw_pr_reviews` | 15,688 |
| `raw_releases` | 248 |

These are cumulative database counts, not the number of new records fetched during that run.

## Task 3: dbt Transformations and Tests

dbt transforms the raw GitHub data into models that are easier to analyze.

### Staging Models

The four staging models are:

- `stg_commits`
- `stg_pull_requests`
- `stg_pr_reviews`
- `stg_releases`

These models prepare the raw records for analysis by extracting relevant fields and converting values into consistent data types.

### Fact Models

The pipeline builds two fact models:

**`fct_pull_requests`** calculates information about pull request outcomes and timing, including time to first review and time to merge.

**`fct_releases`** prepares release activity for analysis, including information about the timing of published releases.

### Mart Models

The two marts summarize repository activity at different levels.

**`mart_repo_monthly`** measures repository activity by month, allowing comparisons of commit activity, contributors, and pull request timing over time.

**`mart_health_inputs`** summarizes the metrics used to calculate repository health scores across the analysis window.

### dbt Tests

The project uses built-in dbt tests to check uniqueness, missing values, relationships between records, and accepted values.

It also includes custom tests to check that:

- Pull requests are not closed or merged before their creation dates.
- Reviews are not submitted before their associated pull requests were created.

The dbt build is executed within the Prefect transformation task.

In the November 4 successful run, **all 38 dbt operations passed**, including 8 models and 30 data tests, with no warnings or errors.

## Task 4: Data Validation

While dbt tests check the correctness of individual models, the validation stage checks the pipeline more broadly.

The validation task connects to DuckDB and performs several checks.

### Data Completeness

The pipeline compares saved JSON records with the raw database tables to identify records that were extracted but not loaded.

It also compares raw and staging row counts to check whether records were lost during transformation.

In the successful run, all four raw and staging table counts matched.

The pipeline also checks whether each repository has commits in every complete month of the analysis window. This check passed for all three repositories.

### Outlier Detection

I used two approaches to identify unusual activity.

First, I flag pull requests that took more than 365 days to merge. This is a fixed threshold intended to identify unusually long merge times.

Second, I use the interquartile range (IQR) method to identify weeks with unusually high commit activity. A week is flagged when its commit count exceeds:

```text
Q3 + 1.5 × (Q3 - Q1)
```

These observations are reported rather than automatically removed. An unusually long merge time or high commit count could represent legitimate project activity, so I did not want to assume that every outlier was an error.

### Descriptive Statistics

The validation task also calculates median and 90th percentile time to first review and time to merge, along with commits per week and releases per year.

These statistics provide additional context for interpreting repository performance.

## Task 5: Repository Health Modeling

For this project, I define open-source repository health primarily through the contributor experience.

I wanted to measure whether contributions are successfully integrated, whether contributors receive timely feedback, and whether proposed work becomes neglected.

Rather than relying on repository size or total commit volume, I selected five metrics across three dimensions.

### Health Metrics

| Dimension | Metric | Healthier direction |
|---|---|---|
| Throughput | Merge rate | Higher |
| Backlog | Stale open PR percentage | Lower |
| Responsiveness | PRs reviewed within 7 days | Higher |
| Responsiveness | Median time to merge | Lower |
| Responsiveness | First review time trend | Lower |

**Merge rate** measures the proportion of closed pull requests that were successfully merged. A higher value suggests that proposed contributions are more frequently integrated.

**Stale open PR percentage** measures the share of open pull requests that have been inactive for an extended period. A lower value suggests that fewer contributions are being left unattended.

**PRs reviewed within 7 days** measures how consistently contributors receive timely feedback. A higher value indicates more responsive review activity.

**Median time to merge** measures how long accepted contributions take to be integrated. A lower value indicates a shorter process for merging contributions.

**First review time trend** measures how review responsiveness changes over time. A lower trend indicates improving or faster review times.

### Normalization and Weighting

Because these metrics use different units and scales, I apply min-max normalization to convert them to scores between 0 and 1.

For metrics where higher values indicate better health:

```text
(value - minimum) / (maximum - minimum)
```

For metrics where lower values indicate better health:

```text
(maximum - value) / (maximum - minimum)
```

If all three repositories have the same value for a metric, the normalized score is set to 0.5.

I give each of the five metrics an equal weight of 20% when calculating the overall health score. My reasoning is that each metric represents a different part of the contributor experience, and I did not want to prioritize one without a stronger justification.

The three dimension scores are also calculated separately. Throughput and backlog each contain one metric, while responsiveness is the average of its three metrics.

Because responsiveness contains three of the five metrics, it has a larger influence on the overall score than either of the other dimensions.

### Repository Rankings

The November 4, 2026 pipeline run produced the following rankings:

| Rank | Repository | Overall | Throughput | Backlog | Responsiveness |
|---|---|---:|---:|---:|---:|
| 1 | statsmodels/statsmodels | 0.674 | 1.000 | 0.371 | 0.667 |
| 2 | numpy/numpy | 0.622 | 0.741 | 1.000 | 0.457 |
| 3 | networkx/networkx | 0.200 | 0.000 | 0.000 | 0.333 |

Under this model, statsmodels ranked first, followed by NumPy and NetworkX.

Statsmodels performed especially well in throughput, while NumPy had the strongest backlog score. NetworkX received the lowest overall score among the three repositories.

These rankings represent relative performance under the selected metrics and weights. They should not be interpreted as an absolute measure of software quality.

### Model Limitations

One important limitation is that the model compares only three repositories. Min-max normalization makes the scores relative to these repositories, so adding more projects could change the rankings.

Additionally, a low merge rate does not necessarily indicate poor project health. Maintainers may intentionally reject contributions that do not meet project standards. Similarly, a stale pull request may be waiting on a dependency or future release rather than being neglected.

The model also does not directly measure code quality, contributor satisfaction, or the distribution of work across contributors.

Future improvements could include contributor retention, release cadence consistency, and measures of contributor diversity.

## Task 6: Visualizations

The pipeline generates three visualizations and saves them as PNG files in the `plots/` directory.

### 1. Repository Health Dimension Profile

![Repository health dimension profile](plots/dimension_profile.png)

This visualization compares the three repositories across throughput, backlog, and responsiveness.

It shows that the repositories have different strengths rather than one repository performing best in every category. Statsmodels has the strongest throughput score, while NumPy performs best in backlog. NetworkX scores lower across all three dimensions.

This helps explain why the overall rankings differ and shows which dimensions contribute most to each repository's score.

### 2. Repository Trends Over Time

![Repository trends over time](plots/trends_over_time.png)

This visualization tracks median time to first review, median time to merge, and monthly commits for each repository.

Looking at these metrics over time is useful because repository health is not necessarily consistent. A project might have strong overall performance while still experiencing periods of slower reviews or unusually high activity.

The trends show noticeable differences in activity and responsiveness across the three repositories. NumPy maintained relatively consistent commit activity throughout the analysis window, while statsmodels experienced several large spikes in commits during 2026. Statsmodels also showed the greatest variation in review and merge times, with occasional delays much longer than those of the other repositories. NetworkX generally had fewer commits and more moderate fluctuations in review and merge times. Overall, these patterns suggest that higher activity does not necessarily correspond to faster or more consistent responses to contributors.

### 3. Repository Health Relationships

![Repository health relationships](plots/relationships.png)

This scatter plot compares median time to first review and merge rate, with bubble size representing average monthly active contributors.

The visualization allows me to examine whether repositories with faster review times also have higher merge rates and how contributor activity differs between projects.

Because the analysis includes only three repositories, the plot is primarily descriptive rather than evidence of a broader statistical relationship.

NumPy had the shortest median time to first review at approximately 7.5 hours, along with a merge rate of about 84.5%. It also had the largest bubble, indicating the highest average number of monthly active contributors. Statsmodels had the highest merge rate at approximately 90%, although its median first review time was longer at around 14 hours. NetworkX had a similar review time of approximately 13 hours but the lowest merge rate at around 69%. These results suggest that faster reviews and higher contributor activity do not necessarily lead to higher merge rates.

## Extended Features

### REST vs GraphQL Comparison

The project includes an optional comparison between REST and GraphQL using a sample of 20 recently updated pull requests from `networkx/networkx`.

The comparison records API request counts, runtime, pull request counts, and review counts.

This is intended to demonstrate the potential efficiency of GraphQL when retrieving related data. It is a limited sample rather than a fully equivalent-workload benchmark, since the two APIs may return different review counts.

I compared REST and GraphQL using 20 recently updated pull requests from `networkx/networkx`, retrieving up to 10 reviews per pull request.

| API | HTTP Requests | Runtime (s) | PRs | Reviews |
|---|---:|---:|---:|---:|
| REST | 21 | 11.27 | 20 | 44 |
| GraphQL | 1 | 0.82 | 20 | 44 |

GraphQL completed the sample using only one HTTP request compared to REST's 21 requests, representing a 95.2% reduction. It was also approximately 13.7 times faster. Both approaches returned 20 pull requests and 44 reviews. This demonstrates how GraphQL can reduce the number of requests needed to retrieve related data. However, the comparison uses a limited sample and should not be interpreted as a comprehensive performance benchmark.

### API Request Odometer

The pipeline tracks the number of GitHub API requests made during execution using a shared counter protected by a thread lock.

The total is logged at the end of the Prefect flow.

### Monthly Deployment

The project includes a Prefect deployment configured to run on the 28th of each month.

Setup instructions and evidence of a manually triggered deployment are documented separately in `DEPLOYMENTS.md`.

## Pipeline Execution Evidence

A successful incremental pipeline run was completed on November 4, 2026.

**Prefect flow:** `github-pipeline`  
**Flow run:** `simple-foxhound`  
**Final state:** Completed  
**API requests:** 12  
**dbt results:** 38 passed, 0 warnings, 0 errors  
**Visualizations:** 3 PNG files saved

Prefect run:

https://sds-prefect.pods.uvarc.io/runs/flow-run/e2c407aa-b19f-467a-bcfa-00a2c365d7c3

The successful run confirms that extraction, loading, dbt transformations, validation, health scoring, and visualization completed without an exception.

The run also demonstrates incremental extraction using previously saved database watermarks.

Additional execution evidence, including interrupted-run recovery and a manually triggered deployment, should be documented separately.

## Conclusion

This project helped me understand how the different stages of a data pipeline connect, from collecting API responses to producing an interpretable model.

One of the most important takeaways was that repository health is more complicated than simply measuring activity. A repository can have a large number of commits or contributors without necessarily providing a better experience for people trying to contribute.

By combining throughput, backlog, and responsiveness metrics, I was able to compare three open-source projects using a more focused definition of health. The results also highlight the importance of understanding the limitations of a composite score and the decisions involved in selecting and weighting metrics.