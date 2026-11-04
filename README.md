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

The token is used to authenticate GitHub API requests and should not be committed to the repository. The deployed pipeline can also access the token through the Prefect Secret block `nnb2pr-pat`.

### Running the Pipeline

Run the full pipeline:

```bash
python main.py
```

Run the optional REST versus GraphQL comparison:

```bash
python main.py --compare
```

Register the monthly Prefect deployment:

```bash
python main.py --deploy
```

The deployment uses the `uvasds-k8s-pool` work pool and is scheduled for the 28th of each month at midnight Eastern. Additional deployment instructions and execution evidence are documented in `DEPLOYMENTS.md`.

The DuckDB database can also be inspected directly using:

```bash
~/.duckdb/cli/latest/duckdb packages.duckdb
```

### Expected Runtime

The pipeline runtime depends on whether it is performing an initial historical extraction or an incremental update.

During a successful clean-clone run on November 4, 2026, the complete pipeline finished in approximately 7 minutes and 10 seconds, making 549 GitHub API requests. This included extracting historical activity beginning January 1, 2024, loading the data, running dbt, validating the results, calculating health scores, and generating the plots.

During a separate incremental run on November 4, 2026, the pipeline completed in approximately 27 seconds and made 12 API requests.

Runtime may vary depending on GitHub API response times, rate limits, and the amount of repository activity.

## Pipeline Architecture

The project uses a single Prefect flow to coordinate six main stages:

1. **Extraction:** Fetch GitHub activity and save API responses as JSON files.
2. **Loading:** Load individual records into DuckDB and update incremental loading state.
3. **Transformations:** Run dbt models and tests to prepare the data for analysis.
4. **Validation:** Check data completeness, identify outliers, and calculate descriptive statistics.
5. **Health Modeling:** Normalize selected metrics and calculate repository health scores.
6. **Visualization:** Generate plots comparing repository health across multiple dimensions.

Each stage depends on the previous stage completing successfully. If a task raises an exception, the flow fails rather than continuing with potentially incomplete data.

Prefect provides task-level execution logs and flow monitoring. The project also writes task-specific log files to the `logs/` directory:

- `extract.log`
- `load.log`
- `dbt.log`
- `validate.log`
- `model.log`
- `plot.log`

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

The pipeline uses `ThreadPoolExecutor` to fetch data from the three repositories concurrently. This allows independent requests to run without waiting for one repository to finish before starting another.

The API request counter is shared across the extraction process and protected by a thread lock, allowing the pipeline to track requests made during concurrent execution.

### Resumability and Incremental Extraction

The pipeline uses the `data/raw/_LOADED` marker and DuckDB's `_load_state` table to determine how to handle subsequent runs.

If `_LOADED` does not exist, the pipeline treats the extraction as incomplete and attempts to resume using previously saved JSON pages.

If `_LOADED` exists, the previous raw data has already been loaded into DuckDB. The pipeline starts a new extraction and uses saved timestamps from `_load_state` to retrieve recent activity.

This approach avoids repeating the entire extraction every time the pipeline runs.

### Resumability Evidence

I tested the pipeline's ability to recover from an interrupted extraction using a separate clean clone of the repository.

First, I started the pipeline and manually interrupted it during the initial historical extraction using `Ctrl+C`. At the time of interruption, 81 JSON files had already been saved in `data/raw/`. The extraction had not reached the loading stage, so the `_LOADED` marker did not exist.

I then restarted the pipeline using:

```bash
python -u main.py 2>&1 | tee resumed_run.log
```

The pipeline recognized that the previous extraction was incomplete and reused the JSON pages that had already been downloaded.

Selected logs from the resumed run:

```text
No completed load marker found. Resuming extraction.

Already saved, skipping: data/raw/networkx__networkx/commits/page_0001.json
Already saved, skipping: data/raw/statsmodels__statsmodels/commits/page_0001.json
Already saved, skipping: data/raw/numpy__numpy/commits/page_0001.json
Already saved, skipping: data/raw/numpy__numpy/commits/page_0002.json

Total API requests this run: 468
Finished in state Completed()
```

The resumed run completed successfully, including loading the data, running dbt transformations and tests, validating the results, calculating health scores, and generating all three visualizations.

For comparison, the uninterrupted clean-clone run made 549 API requests, while the resumed run made 468 requests. This difference is consistent with the pipeline reusing previously saved pages rather than downloading everything again.

This test demonstrates that the pipeline can recover from an interruption during historical extraction without discarding previously collected data.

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

### Idempotent Loading

To verify that the loading task is idempotent, I ran `load_data()` twice on the same saved JSON files without running extraction again. I compared the row counts in all four raw tables before and after each execution.

| Raw table | Before | First rerun | Second rerun |
|---|---:|---:|---:|
| `raw_commits` | 11,975 | 11,975 | 11,975 |
| `raw_pull_requests` | 8,470 | 8,470 | 8,470 |
| `raw_pr_reviews` | 15,688 | 15,688 | 15,688 |
| `raw_releases` | 248 | 248 | 248 |
| **Total** | **36,381** | **36,381** | **36,381** |

Both executions completed successfully, and the row counts remained unchanged. This confirms that reloading the same files does not create duplicate records. The loading task uses `INSERT OR REPLACE` with the combination of repository and record identifier as the primary key.

## Task 3: dbt Transformations and Tests

dbt transforms the raw GitHub data into models that are easier to analyze.

### Raw Sources

The project declares four DuckDB raw tables as dbt sources in `models/sources.yml`:

- `raw_commits`
- `raw_pull_requests`
- `raw_pr_reviews`
- `raw_releases`

The staging models use dbt's `source()` function to reference these tables. This allows dbt to recognize the raw tables as dependencies within the project.

### Staging Models

The four staging models are:

- `stg_commits`
- `stg_pull_requests`
- `stg_pr_reviews`
- `stg_releases`

These models prepare the raw records for analysis by extracting relevant fields and converting values into consistent data types.

The commit, pull request, and review staging models also identify bot activity using an `is_bot` flag.

### Bot Detection Rule

The pipeline identifies bot activity in the commit, pull request, PR review, and release staging models using the same two conditions. A record is flagged as a bot when the GitHub user's type is `Bot` or their username ends with `[bot]`.

For commits and releases, the rule checks the author information, while pull requests and reviews use the associated user information. This helps distinguish automated activity from human contributor activity when analyzing repository health.

### Fact Models

The pipeline builds two fact models.

**`fct_pull_requests`** calculates information about pull request outcomes and timing, including time to first review and time to merge.

**`fct_releases`** prepares release activity for analysis, including information about the timing of published releases.

### Mart Models

The two marts summarize repository activity at different levels.

**`mart_repo_monthly`** measures repository activity by month, allowing comparisons of commit activity, contributors, and pull request timing over time.

**`mart_health_inputs`** summarizes the metrics used to calculate repository health scores across the analysis window.

### Handling Open Pull Requests

When calculating pull request timing metrics, I only include observations where the corresponding event has occurred. For time to first review, pull requests without an eligible review receive a `NULL` value. For time to merge, only successfully merged pull requests have a recorded merge time. Open and closed-but-unmerged pull requests receive `NULL` for this metric.

This allows open pull requests that have already received feedback to contribute to review-time calculations without treating unfinished contributions as completed merges. Reviews submitted by bots or the pull request's own author are excluded when determining the first review. Pull requests that remain open and have not been updated in 180 days are separately flagged as stale.

### dbt Tests

The project uses built-in dbt tests to check uniqueness, missing values, relationships between records, and accepted values.

It also includes custom tests to check that:

- Pull requests are not closed or merged before their creation dates.
- Reviews are not submitted before their associated pull requests were created.

The dbt build is executed within the Prefect transformation task. The task first runs `dbt deps` to install package dependencies and then executes `dbt build`.

On November 4, 2026, I verified the updated dbt source configuration using:

```bash
~/Downloads/Machine_Learning/.venv2/bin/dbt build
```

The results were:

```text
Found 8 models, 30 data tests, 4 sources, 627 macros

Finished running 30 data tests, 8 view models
Completed successfully

PASS=38 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=38
```

All 38 operations passed, including the review-to-PR relationship test and both singular tests.

## Task 4: Data Validation

While dbt tests check the correctness of individual models, the validation stage checks the pipeline more broadly.

The validation task connects to DuckDB and performs several checks.

### Data Completeness

The pipeline compares saved JSON records with the raw database tables to identify records that were extracted but not loaded.

It also compares raw and staging row counts to check whether records were lost during transformation.

In the successful local run, all four raw and staging table counts matched.

The pipeline also checks whether each repository has commits in every complete month of the analysis window. This check passed for all three repositories.

### Outlier Detection

I used two approaches to identify unusual activity.

First, I flagged pull requests that took more than 365 days (8,760 hours) to merge. This fixed threshold identified 16 pull requests across the three repositories.

Second, I used the interquartile range (IQR) method to identify weeks with unusually high commit activity. A week was flagged when its commit count exceeded:

```text
Q3 + 1.5 × (Q3 - Q1)
```

The November 4 validation logs reported the following results:

| Repository | Merge outliers | Weekly commit outliers | Weekly commit cutoff |
|---|---:|---:|---:|
| NetworkX | 4 | 4 | 15.5 |
| NumPy | 5 | 7 | 109.0 |
| statsmodels | 7 | 16 | 38.875 |
| **Total** | **16** | **27** | |

For example, NumPy PR #26214 took approximately 907 days to merge, significantly exceeding the 365-day threshold. Statsmodels also experienced unusually high commit activity during several weeks in 2026, including 362 commits during the week of September 28 compared with its cutoff of approximately 39.

These observations were flagged and reported rather than automatically removed from the dataset. An unusually long merge time or high commit count could represent legitimate project activity rather than an error. I chose to preserve these records so that the analysis would reflect actual repository behavior. The full flagged-record details are available in the validation logs generated by the pipeline.

### Descriptive Statistics

The validation task also calculates median and 90th percentile time to first review and time to merge, along with commits per week and releases per year.

The successful remote run reported:

| Repository | Median first review (hours) | Median merge (hours) | Commits/week | Releases/year |
|---|---:|---:|---:|---:|
| NetworkX | 13.0 | 60.6 | 6.09 | 4.57 |
| NumPy | 7.5 | 5.9 | 52.00 | 14.77 |
| statsmodels | 14.0 | 4.9 | 22.44 | 2.11 |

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

The successful remote deployment on November 4, 2026 produced the following rankings:

| Rank | Repository | Overall | Throughput | Backlog | Responsiveness |
|---|---|---:|---:|---:|---:|
| 1 | statsmodels/statsmodels | 0.677 | 1.000 | 0.385 | 0.667 |
| 2 | numpy/numpy | 0.622 | 0.740 | 1.000 | 0.456 |
| 3 | networkx/networkx | 0.200 | 0.000 | 0.000 | 0.333 |

Under this model, statsmodels ranked first, followed by NumPy and NetworkX.

Statsmodels performed especially well in throughput, while NumPy had the strongest backlog score. NetworkX received the lowest overall score among the three repositories.

These rankings represent relative performance under the selected metrics and weights. They should not be interpreted as an absolute measure of software quality.

The saved dimension profile plot was generated from an earlier run and shows a slightly different statsmodels overall score of 0.674. The table above reflects the latest successful remote execution.

### Model Limitations

One important limitation is that the model compares only three repositories. Min-max normalization makes the scores relative to these repositories, so adding more projects could change the rankings.

Additionally, a low merge rate does not necessarily indicate poor project health. Maintainers may intentionally reject contributions that do not meet project standards. Similarly, a stale pull request may be waiting on a dependency or future release rather than being neglected.

The model also does not directly measure code quality, contributor satisfaction, or the distribution of work across contributors.

Future improvements could include contributor retention, release cadence consistency, and measures of contributor diversity.

## Task 6: Visualizations

The pipeline generates three visualizations and saves them as PNG files in the `plots/` directory.

The visualizations use consistent repository colors: blue for statsmodels, orange for NumPy, and green for NetworkX.

### 1. Repository Health Dimension Profile

![Repository health dimension profile](plots/dimension_profile.png)

This visualization compares the three repositories across throughput, backlog, and responsiveness. Each repository is ordered by its overall health ranking, with the rank and score included in its label. It shows that the repositories have different strengths rather than one repository performing best in every category. Statsmodels has the strongest throughput score, while NumPy performs best in backlog. NetworkX scores lower across all three dimensions. This helps explain why the overall rankings differ and shows which dimensions contribute most to each repository's score.

### 2. Repository Trends Over Time

![Repository trends over time](plots/trends_over_time.png)

This visualization tracks median time to first review, median time to merge, and monthly commits for each repository. Looking at these metrics over time is useful because repository health is not necessarily consistent. NumPy maintained relatively consistent commit activity throughout the analysis window, while statsmodels experienced several large spikes in commits during 2026. Statsmodels also showed the greatest variation in review and merge times, with occasional delays much longer than those of the other repositories. NetworkX generally had fewer commits and more moderate fluctuations in review and merge times. Overall, these patterns suggest that higher activity does not necessarily correspond to faster or more consistent responses to contributors.

### 3. Repository Health Relationships

![Repository health relationships](plots/relationships.png)

This scatter plot compares median time to first review and merge rate, with bubble size representing average monthly active contributors. NumPy had the shortest median time to first review at approximately 7.5 hours, along with a merge rate of about 84.5%. It also had the largest bubble, indicating the highest average number of monthly active contributors. Statsmodels had the highest merge rate at approximately 90%, although its median first review time was longer at around 14 hours. NetworkX had a similar review time of approximately 13 hours but the lowest merge rate at around 69%. These results suggest that faster reviews and higher contributor activity do not necessarily lead to higher merge rates. Because the analysis includes only three repositories, the plot is primarily descriptive rather than evidence of a broader statistical relationship.

## Extended Features

### REST vs GraphQL Comparison

The project includes an optional comparison between REST and GraphQL using a sample of 20 recently updated pull requests from `networkx/networkx`.

The comparison records API request counts, runtime, pull request counts, and review counts.

I compared REST and GraphQL using 20 recently updated pull requests from `networkx/networkx`, retrieving up to 10 reviews per pull request.

| API | HTTP Requests | Runtime (s) | PRs | Reviews |
|---|---:|---:|---:|---:|
| REST | 21 | 11.27 | 20 | 44 |
| GraphQL | 1 | 0.82 | 20 | 44 |

GraphQL completed the sample using only one HTTP request compared to REST's 21 requests, representing a 95.2% reduction. It was also approximately 13.7 times faster. Both approaches returned 20 pull requests and 44 reviews. This demonstrates how GraphQL can reduce the number of requests needed to retrieve related data. However, the comparison uses a limited sample and should not be interpreted as a comprehensive performance benchmark.

### API Request Odometer

The pipeline tracks the number of GitHub API requests made during execution using a shared counter protected by a thread lock.

The total is logged at the end of the Prefect flow.

Recorded request counts include:

| Run | API requests |
|---|---:|
| Clean-clone historical run, November 4 | 549 |
| Successful local incremental run, November 4 | 12 |
| Successful manually triggered remote deployment | 549 |

The clean-clone historical run completed successfully on November 4, 2026, making 549 API requests in approximately 7 minutes and 10 seconds.

The final logs reported:

```text
Total API requests this run: 549
Finished in state Completed()
```

The incremental run made only 12 API requests because it used previously saved data and database watermarks rather than repeating the full historical extraction.

These results demonstrate how the pipeline tracks API usage and reduces unnecessary requests during subsequent executions.

### Monthly Deployment

The project includes a Prefect deployment configured to run on the 28th of each month at midnight Eastern.

The deployment uses:

- **Deployment:** `github-pipeline/nnb2pr-deployment`
- **Work pool:** `uvasds-k8s-pool`
- **Source repository:** `https://github.com/HelenBedsole/Data_Project_2.git`
- **Authentication:** Prefect Secret block `nnb2pr-pat`

The deployment was registered using:

```bash
python main.py --deploy
```

A manually triggered remote run completed successfully on November 4, 2026.

Successful remote run:

https://sds-prefect.pods.uvarc.io/runs/flow-run/58089c16-6331-4a27-8fef-5cc22774b50a

Additional deployment details and selected execution logs are documented in `DEPLOYMENTS.md`.

## Pipeline Execution Evidence

### Local Incremental Run

A successful incremental pipeline run was completed on November 4, 2026.

- **Prefect flow:** `github-pipeline`
- **Flow run:** `simple-foxhound`
- **Final state:** Completed
- **API requests:** 12
- **dbt results:** 38 passed, 0 warnings, 0 errors
- **Visualizations:** 3 PNG files saved

Prefect run:

https://sds-prefect.pods.uvarc.io/runs/flow-run/e2c407aa-b19f-467a-bcfa-00a2c365d7c3

This run confirms that extraction, loading, dbt transformations, validation, health scoring, and visualization completed without an exception.

The run also demonstrates incremental extraction using previously saved database watermarks.

### Remote Deployment Run

The pipeline was also executed remotely using the SDS Prefect work pool.

The first remote run encountered a missing dbt package dependency. I updated the dbt task to run `dbt deps` before `dbt build`, committed and pushed the change, and manually triggered the deployment again.

The subsequent remote run completed successfully.

Selected logs:

```text
validate_data-c52
Finished in state Completed()

calculate_health_scores-bdb
Finished in state Completed()

plot_dimension_profile-d17
Saved dimension profile chart.
Finished in state Completed()

plot_trends_over_time-871
Saved trends over time chart.
Finished in state Completed()

plot_relationships-eb4
Saved relationship plot.
Finished in state Completed()

Total API requests this run: 549

prefect.flow_runs
Finished in state Completed()
```

Successful remote run:

https://sds-prefect.pods.uvarc.io/runs/flow-run/58089c16-6331-4a27-8fef-5cc22774b50a

This confirms that the complete pipeline can execute on the remote SDS worker rather than relying on my local environment.

## Conclusion

This project helped me understand how the different stages of a data pipeline connect, from collecting API responses to producing an interpretable model.

One of the most important takeaways was that repository health is more complicated than simply measuring activity. A repository can have a large number of commits or contributors without necessarily providing a better experience for people trying to contribute.

By combining throughput, backlog, and responsiveness metrics, I was able to compare three open-source projects using a more focused definition of health. The results also highlight the importance of understanding the limitations of a composite score and the decisions involved in selecting and weighting metrics.