# Imports
import httpx
from prefect import flow, task, get_run_logger
import os
from dotenv import load_dotenv
from pathlib import Path
import subprocess
import json
from datetime import datetime, timezone
import time
import sys
import logging
import duckdb
import matplotlib.pyplot as plt
from threading import Lock
from concurrent.futures import ThreadPoolExecutor
from prefect.blocks.system import Secret
from prefect.runner.storage import GitRepository
from prefect.schedules import Cron

# CONFIGURATION AND SETUP

# Load environment variables for local execution
load_dotenv()

# Use the local token if available, otherwise load the Prefect Secret
github_token = os.getenv("GITHUB_TOKEN")
if not github_token:
    github_token = Secret.load("nnb2pr-pat").get()

# Define headers for GitHub API requests
headers = {
    "Authorization": f"Bearer {github_token}",
    "Accept": "application/vnd.github.v3+json"
}

# Define the list of repositories to analyze (Choice: A)
repositories = [
    "numpy/numpy",
    "networkx/networkx",
    "statsmodels/statsmodels"
]

# Define colors for each repository for visualization purposes
repo_colors = {
    "statsmodels/statsmodels": "steelblue",
    "numpy/numpy": "darkorange",
    "networkx/networkx": "seagreen"
}

# Define the endpoints to fetch from the GitHub API
endpoints = ["commits", "pulls", "reviews", "releases"]

# Define the parameters for each endpoint of the GitHub API
endpoint_params = {
    "commits": {
        "since": "2024-01-01T00:00:00Z",
        "per_page": 100
    },
    "pulls": {
        "state": "all",
        "sort": "updated",
        "direction": "desc",
        "per_page": 100
    },
    "reviews": {
        "per_page": 100
    },
    "releases": {
        "per_page": 100
    }
}

# Define the base URL for the GitHub API
base_url = "https://api.github.com/repos"

# Define the directory for storing raw data
raw_dir = Path("data/raw")

# Define the path to the DuckDB database file
db_path = Path("packages.duckdb")

# Api request counter and lock for thread safety
api_requests = 0
api_lock = Lock()
rate_limit_lock = Lock()

# Api request counting function
def count_api_request():
    global api_requests
    with api_lock:
        api_requests += 1

# Rate limit handling
last_request_time = 0

def wait_for_rate_limit():
    global last_request_time
    with rate_limit_lock:
        elapsed = time.monotonic() - last_request_time
        if elapsed < 0.2:
            time.sleep(0.2 - elapsed)
        last_request_time = time.monotonic()

# Save Prefect task messages to a separate log file for each core task.

# Save Prefect task messages to a separate log file for each core task.
def task_logger(name):
    logger = get_run_logger()
    base_logger = logger.logger

    log_dir = Path("logs")
    log_dir.mkdir(exist_ok=True)
    log_path = (log_dir / f"{name}.log").resolve()

    if not any(
        isinstance(h, logging.FileHandler)
        and Path(h.baseFilename) == log_path
        for h in base_logger.handlers
    ):
        handler = logging.FileHandler(log_path, encoding="utf-8")
        handler.setFormatter(
            logging.Formatter("%(asctime)s %(levelname)s %(message)s")
        )
        base_logger.addHandler(handler)

    return logger

# HELPER FUNCTIONS

def read_json_file(file_path):
    with open(file_path, "r") as file:
        return json.load(file)

def get_record_timestamp(endpoint, record):
    if endpoint == "commits":
        return record["commit"]["committer"]["date"]
    elif endpoint == "pulls":
        return record.get("updated_at")
    elif endpoint == "reviews":
        return record.get("submitted_at")
    elif endpoint == "releases":
        return record.get("published_at") # release objects generally provide published_at and created_at

def update_load_state(con, repo, endpoint, latest_updated_at):
    con.execute(
        """
        INSERT OR REPLACE INTO _load_state
        VALUES (?, ?, ?, ?)
        """,
        [
            repo,
            endpoint,
            latest_updated_at,
            datetime.now(timezone.utc).replace(tzinfo=None),
        ],
    )

# GITHUB API FETCHING AND SAVING

@task(retries=3, retry_delay_seconds=10)
def fetch_data(url, params):
    while True:
        wait_for_rate_limit()
        count_api_request()
        response = httpx.get(url, headers=headers, params=params, timeout=60)
        remaining = response.headers.get("X-RateLimit-Remaining")
        reset = response.headers.get("X-RateLimit-Reset")
        retry_after = response.headers.get("Retry-After")

        # Handle primary rate limits
        if remaining is not None and reset is not None:
            if int(remaining) <= 10:
                wait_seconds = int(reset) - int(time.time()) + 5

                if wait_seconds > 0:
                    print(
                        f"Rate limit low ({remaining} remaining). "
                        f"Waiting {wait_seconds} seconds..."
                    )
                    time.sleep(wait_seconds)

        # Handle secondary rate limits
        if response.status_code in (403, 429):
            if retry_after is not None:
                wait_seconds = int(retry_after) + 1
                print(f"Secondary rate limit. Waiting {wait_seconds} seconds...")
                time.sleep(wait_seconds)
                continue

            if remaining == "0" and reset is not None:
                time.sleep(max(1, int(reset) - int(time.time()) + 5))
                continue

        response.raise_for_status()
        return response

@task(retries=3, retry_delay_seconds=10)
def fetch_graphql(query, variables):

    url = "https://api.github.com/graphql"

    while True:
        wait_for_rate_limit()
        count_api_request()

        response = httpx.post(
            url,
            headers=headers,
            json={
                "query": query,
                "variables": variables
            },
            timeout=60
        )

        remaining = response.headers.get("X-RateLimit-Remaining")
        reset = response.headers.get("X-RateLimit-Reset")
        retry_after = response.headers.get("Retry-After")

        if response.status_code in (403, 429):
            if retry_after is not None:
                wait_seconds = int(retry_after) + 1
                print(f"Rate limited. Waiting {wait_seconds} seconds...")
                time.sleep(wait_seconds)
                continue

            if remaining == "0" and reset is not None:
                wait_seconds = max(1, int(reset) - int(time.time()) + 5)
                time.sleep(wait_seconds)
                continue

        response.raise_for_status()

        result = response.json()

        if "errors" in result:
            raise ValueError(result["errors"])

        rate_limit = result["data"].get("rateLimit")

        if rate_limit:
            print(
                f"GraphQL cost: {rate_limit['cost']} | "
                f"Remaining: {rate_limit['remaining']}"
            )
            if rate_limit["remaining"] <= 10:
                reset_at = datetime.fromisoformat(rate_limit["resetAt"].replace("Z", "+00:00"))
                wait_seconds = max(0, (reset_at - datetime.now(timezone.utc)).total_seconds() + 5)
                if wait_seconds:
                    print(f"GraphQL rate limit low. Waiting {wait_seconds:.0f} seconds...")
                    time.sleep(wait_seconds)

        return result["data"]

PULL_REQUEST_QUERY = """
    query($owner: String!, $name: String!, $cursor: String) {
        rateLimit {
            cost
            remaining
            resetAt
        }
        repository(owner: $owner, name: $name) {
            pullRequests(
                first: 100
                after: $cursor
                states: [OPEN, CLOSED, MERGED]
                orderBy: {field: UPDATED_AT, direction: DESC}
            ) {
                pageInfo {
                    hasNextPage
                    endCursor
                }
                nodes {
                    number
                    title
                    state
                    createdAt
                    updatedAt
                    closedAt
                    mergedAt
                    url
                    author {
                        login
                        __typename
                    }
                    reviews(first: 10) {
                        pageInfo {
                            hasNextPage
                            endCursor
                        }
                        nodes {
                            databaseId
                            state
                            submittedAt
                            author {
                                login
                                __typename
                            }
                        }
                    }
                }
            }
        }
    }
    """

REVIEW_QUERY = """
query($owner: String!, $name: String!, $number: Int!, $cursor: String) {
    rateLimit {
        cost
        remaining
        resetAt
    }
    repository(owner: $owner, name: $name) {
        pullRequest(number: $number) {
            reviews(first: 100, after: $cursor) {
                pageInfo {
                    hasNextPage
                    endCursor
                }
                nodes {
                    databaseId
                    state
                    submittedAt
                    author {
                        login
                        __typename
                    }
                }
            }
        }
    }
}
"""

def convert_graphql_pull(pr):
    return {
        "number": pr["number"],
        "title": pr["title"],
        "state": "closed" if pr["state"] == "MERGED" else pr["state"].lower(),
        "created_at": pr["createdAt"],
        "updated_at": pr["updatedAt"],
        "closed_at": pr["closedAt"],
        "merged_at": pr["mergedAt"],
        "html_url": pr["url"],
        "user": {
            "login": pr["author"]["login"] if pr["author"] else None,
            "type": (
                "Bot"
                if pr["author"] and pr["author"].get("__typename") == "Bot"
                else "User"
            )
        }
    }

def convert_graphql_review(review, repository, pr_number):
    return {
        "id": review["databaseId"],
        "pull_request_url": f"{base_url}/{repository}/pulls/{pr_number}",
        "user": {
            "login": review["author"]["login"] if review["author"] else None,
            "type": (
                "Bot"
                if review["author"] and review["author"].get("__typename") == "Bot"
                else "User"
            )
        },
        "state": review["state"],
        "submitted_at": review["submittedAt"]
    }

def save_page(repository, endpoint, page, response, data, pr_number=None):
    if endpoint == "reviews":
        filename = f"pr_{pr_number}_page_{page:04d}.json"
    else:
        filename = f"page_{page:04d}.json"

    file_path = (
        raw_dir
        / repository.replace("/", "__")
        / endpoint
        / filename
    )
    file_path.parent.mkdir(parents=True, exist_ok=True)

    metadata = {
        "repo": repository,
        "endpoint": endpoint,
        "url": str(response.url),
        "next_url": (
            response.links["next"]["url"]
            if "next" in response.links
            else None
        ),
        "page": page,
        "fetched_at": datetime.now(timezone.utc).isoformat(),
        "data": data
    }

    temp_path = file_path.with_suffix(".tmp")

    with open(temp_path, "w") as file:
        json.dump(metadata, file, indent=2)

    temp_path.replace(file_path)

def save_graphql_page(repository, endpoint, page, data, pr_number=None, next_cursor=None):
    if endpoint == "reviews":
        filename = f"pr_{pr_number}_page_{page:04d}.json"
    else:
        filename = f"page_{page:04d}.json"

    file_path = (
        raw_dir
        / repository.replace("/", "__")
        / endpoint
        / filename
    )

    file_path.parent.mkdir(parents=True, exist_ok=True)

    metadata = {
        "repo": repository,
        "endpoint": endpoint,
        "url": "https://api.github.com/graphql",
        "next_url": None,
        "next_cursor": next_cursor,
        "page": page,
        "fetched_at": datetime.now(timezone.utc).isoformat(),
        "data": data
    }

    temp_path = file_path.with_suffix(".tmp")

    with open(temp_path, "w") as file:
        json.dump(metadata, file, indent=2)

    temp_path.replace(file_path)

def page_is_saved(repository, endpoint, page, pr_number=None):
    if endpoint == "reviews":
        filename = f"pr_{pr_number}_page_{page:04d}.json"
    else:
        filename = f"page_{page:04d}.json"

    file_path = (
        raw_dir
        / repository.replace("/", "__")
        / endpoint
        / filename
    )

    if not file_path.exists():
        return False

    try:
        with open(file_path, "r") as file:
            saved_data = json.load(file)

        return (
            saved_data.get("repo") == repository
            and saved_data.get("page") == page
            and "data" in saved_data
        )
    except (json.JSONDecodeError, OSError):
        return False

# GITHUB EXTRACTION TASK

@task(log_prints=True)
def extract_data():
    logger = task_logger("extract")
    window_start = "2024-01-01T00:00:00Z"
    load_state = []

    if db_path.exists():
        con = duckdb.connect(str(db_path), read_only=True)

        table_exists = con.execute("""
            SELECT COUNT(*)
            FROM information_schema.tables
            WHERE table_name = '_load_state'
        """).fetchone()[0]

        if table_exists:
            load_state = con.execute(
                "SELECT repo, endpoint, latest_updated_at FROM _load_state"
            ).fetchall()

        con.close()

    watermarks = {
        (repo, endpoint): timestamp
        for repo, endpoint, timestamp in load_state
    }
    
    previously_loaded = (raw_dir / "_LOADED").exists()

    if previously_loaded:
        import shutil
        shutil.rmtree(raw_dir)
    raw_dir.mkdir(parents=True, exist_ok=True)

    if previously_loaded:
        print("Previous load completed. Starting incremental extraction.")
        print("Using saved database watermarks for incremental extraction.")
    else:
        print("No completed load marker found. Resuming extraction.")
        print("Using the original analysis window for initial extraction.")


    # Fetch commits and releases concurrently across repositories
    def extract_rest_repository(repository):
        for endpoint in ["commits", "releases"]:
            params = endpoint_params[endpoint].copy()
            if endpoint == "commits" and previously_loaded:
                watermark = watermarks.get((repository, endpoint))
                if watermark is not None:
                    params["since"] = watermark.isoformat() + "Z"
            url = f"{base_url}/{repository}/{endpoint}"
            page = 1

            while True:
                if not previously_loaded and page_is_saved(repository, endpoint, page):
                    file_path = (
                        raw_dir / repository.replace("/", "__")
                        / endpoint / f"page_{page:04d}.json"
                    )
                    with open(file_path, "r") as file:
                        saved = json.load(file)

                    print(f"Already saved, skipping: {file_path}")

                    if "next_url" in saved:
                        url = saved["next_url"]
                        if not url:
                            break
                    else:
                        # Support files saved before next_url was added
                        if len(saved["data"]) < 100:
                            break
                        url = str(
                            httpx.URL(saved["url"]).copy_merge_params(
                                {"page": str(page + 1)}
                            )
                        )

                    page += 1
                    continue

                response = fetch_data(url, params if page == 1 else None)
                data = response.json()
                save_page(repository, endpoint, page, response, data)
                print(repository, f"page {page} {endpoint} saved:", len(data))

                next_page = response.links.get("next")
                if not next_page:
                    break

                url = next_page["url"]
                page += 1

    with ThreadPoolExecutor(max_workers=3) as executor:
        list(executor.map(extract_rest_repository, repositories))

    # Fetch pull requests and reviews concurrently across repositories
    def extract_graphql_repository(repository):
        owner, name = repository.split("/")
        pulls_watermark = watermarks.get((repository, "pulls")) if previously_loaded else None
        cutoff = pulls_watermark.isoformat() + "Z" if pulls_watermark else window_start

        cursor = None
        page = 1
        repository_complete = False

        # Resume from the last saved GraphQL page
        if not previously_loaded:
            while page_is_saved(repository, "pulls", page):
                file_path = (
                    raw_dir / repository.replace("/", "__")
                    / "pulls" / f"page_{page:04d}.json"
                )

                saved = read_json_file(file_path)
                cursor = saved.get("next_cursor")

                print(f"Already saved GraphQL pulls page {page}: {repository}")

                if cursor is None:
                    repository_complete = True
                    break  # No more pages to fetch

                page += 1

        if repository_complete:
            return

        while True:
            result = fetch_graphql(
                PULL_REQUEST_QUERY,
                {"owner": owner, "name": name, "cursor": cursor}
            )

            pulls = result["repository"]["pullRequests"]
            nodes = pulls["nodes"]

            # Keep PRs created or updated during the analysis window
            selected = [
                pr for pr in nodes
                if pr["createdAt"] >= window_start and pr["updatedAt"] >= cutoff
            ]

            converted_pulls = [convert_graphql_pull(pr) for pr in selected]

            # Save reviews for each selected PR
            for pr in selected:
                pr_number = pr["number"]
                reviews = pr["reviews"]
                review_page = 1

                while True:
                    converted_reviews = [
                        convert_graphql_review(review, repository, pr_number)
                        for review in reviews["nodes"]
                        if review["databaseId"] is not None
                    ]

                    save_graphql_page(
                        repository, "reviews", review_page,
                        converted_reviews,
                        pr_number=pr_number,
                        next_cursor=(reviews["pageInfo"]["endCursor"]
                             if reviews["pageInfo"]["hasNextPage"] else None)
                    )

                    if not reviews["pageInfo"]["hasNextPage"]:
                        break

                    more = fetch_graphql(
                        REVIEW_QUERY,
                        {
                            "owner": owner,
                            "name": name,
                            "number": pr_number,
                            "cursor": reviews["pageInfo"]["endCursor"]
                        }
                    )

                    reviews = more["repository"]["pullRequest"]["reviews"]
                    review_page += 1

            save_graphql_page(
                repository, "pulls", page, converted_pulls,
                next_cursor=(pulls["pageInfo"]["endCursor"]
                             if pulls["pageInfo"]["hasNextPage"] and
                             (not nodes or nodes[-1]["updatedAt"] >= cutoff) else None)
            )

            print(repository, f"GraphQL pulls page {page} saved:", len(converted_pulls))

            if not pulls["pageInfo"]["hasNextPage"] or (nodes and nodes[-1]["updatedAt"] < cutoff):
                break

            cursor = pulls["pageInfo"]["endCursor"]
            page += 1

    with ThreadPoolExecutor(max_workers=3) as executor:
        list(executor.map(extract_graphql_repository, repositories))


# DATABASE LOADING

@task(log_prints=True)
def load_data():
    logger = task_logger("load")

    # Load the latest timestamps from the database to determine the watermark for incremental loading
    latest_timestamps = {}

    con = duckdb.connect(str(db_path))

    con.execute("""
        CREATE TABLE IF NOT EXISTS _load_state (
            repo VARCHAR,
            endpoint VARCHAR,
            latest_updated_at TIMESTAMP,
            load_completed_at TIMESTAMP,
            PRIMARY KEY (repo, endpoint)
        )
    """)

    existing_state = con.execute("""
        SELECT repo, endpoint, latest_updated_at
        FROM _load_state
    """).fetchall()

    for repo, endpoint, timestamp in existing_state:
        latest_timestamps[(repo, endpoint)] = (
            timestamp.isoformat() if timestamp is not None else None
        )

    for repo in repositories:
        for endpoint in endpoints:
            latest_timestamps.setdefault((repo, endpoint), None)

    # Commits Table
    con.execute("""
        CREATE TABLE IF NOT EXISTS raw_commits (
            repo VARCHAR,
            id VARCHAR,
            updated_at TIMESTAMP,
            fetched_at TIMESTAMP,
            source_file VARCHAR,
            payload JSON,
            PRIMARY KEY (repo, id)
        )
    """)

    # Pull Requests Table
    con.execute("""
        CREATE TABLE IF NOT EXISTS raw_pull_requests (
            repo VARCHAR,
            id VARCHAR,
            updated_at TIMESTAMP,
            fetched_at TIMESTAMP,
            source_file VARCHAR,
            payload JSON,
            PRIMARY KEY (repo, id)
        )
    """)

    # Pull Request Reviews Table
    con.execute("""
        CREATE TABLE IF NOT EXISTS raw_pr_reviews (
            repo VARCHAR,
            id VARCHAR,
            updated_at TIMESTAMP,
            fetched_at TIMESTAMP,
            source_file VARCHAR,
            payload JSON,
            PRIMARY KEY (repo, id)
        )
    """)

    # Releases Table
    con.execute("""
        CREATE TABLE IF NOT EXISTS raw_releases (
            repo VARCHAR,
            id VARCHAR,
            updated_at TIMESTAMP,
            fetched_at TIMESTAMP,
            source_file VARCHAR,
            payload JSON,
            PRIMARY KEY (repo, id)
        )
    """)

    # Load State Table
    con.execute("""
        CREATE TABLE IF NOT EXISTS _load_state (
            repo VARCHAR,
            endpoint VARCHAR,
            latest_updated_at TIMESTAMP,
            load_completed_at TIMESTAMP,
            PRIMARY KEY (repo, endpoint)
        )
    """)

    print("Raw data folder exists:", raw_dir.exists())
    # Load saved commit pages
    commit_files = list(raw_dir.glob("*/commits/*.json"))
    for file_path in commit_files:
        page_data = read_json_file(file_path)
        commits = page_data["data"]
        repo = page_data["repo"]
        fetched_at = page_data["fetched_at"]
        for commit in commits:
            commit_id = commit["sha"]
            updated_at = get_record_timestamp("commits", commit)
            timestamp_key = (repo, "commits")
            current_latest = latest_timestamps.get(timestamp_key)
            if current_latest is None or updated_at > current_latest:
                latest_timestamps[timestamp_key] = updated_at
            payload = json.dumps(commit)
            con.execute(
                """
                INSERT OR REPLACE INTO raw_commits
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                [
                    repo,
                    commit_id,
                    updated_at,
                    fetched_at,
                    str(file_path),
                    payload,
                ],
            )
    print("Commit page files found:", len(commit_files))
    # Load saved pull request pages
    pull_files = list(raw_dir.glob("*/pulls/*.json"))
    print("Pull request page files found:", len(pull_files))
    for file_path in pull_files:
        page_data = read_json_file(file_path)
        pulls = page_data["data"]
        repo = page_data["repo"]
        fetched_at = page_data["fetched_at"]
        for pull in pulls:
            pull_id = str(pull["number"])
            updated_at = pull["updated_at"]
            timestamp_key = (repo, "pulls")
            current_latest = latest_timestamps.get(timestamp_key)
            if current_latest is None or updated_at > current_latest:
                latest_timestamps[timestamp_key] = updated_at
            payload = json.dumps(pull)
            con.execute(
                """
                INSERT OR REPLACE INTO raw_pull_requests
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                [
                    repo,
                    pull_id,
                    updated_at,
                    fetched_at,
                    str(file_path),
                    payload,
                ],
            )
        # Load saved pull request review pages
    review_files = list(raw_dir.glob("*/reviews/*.json"))
    print("Review page files found:", len(review_files))
    # Load saved pull request review pages
    for file_path in review_files:
        page_data = read_json_file(file_path)
        reviews = page_data["data"]
        repo = page_data["repo"]
        fetched_at = page_data["fetched_at"]
        for review in reviews:
            review_id = str(review["id"])
            updated_at = review.get("submitted_at")
            timestamp_key = (repo, "reviews")
            current_latest = latest_timestamps.get(timestamp_key)

            if updated_at is not None:
                if current_latest is None or updated_at > current_latest:
                    latest_timestamps[timestamp_key] = updated_at
            payload = json.dumps(review)
            con.execute(
                """
                INSERT OR REPLACE INTO raw_pr_reviews
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                [
                    repo,
                    review_id,
                    updated_at,
                    fetched_at,
                    str(file_path),
                    payload,
                ],
            )
        # Load saved release pages
    release_files = list(raw_dir.glob("*/releases/*.json"))
    print("Release page files found:", len(release_files))
    # Load saved release pages
    for file_path in release_files:
        page_data = read_json_file(file_path)
        releases = page_data["data"]
        repo = page_data["repo"]
        fetched_at = page_data["fetched_at"]
        for release in releases:
            release_id = str(release["id"])
            updated_at = get_record_timestamp("releases", release)
            timestamp_key = (repo, "releases")
            current_latest = latest_timestamps.get(timestamp_key)
            if updated_at is not None:
                if current_latest is None or updated_at > current_latest:
                    latest_timestamps[timestamp_key] = updated_at
            payload = json.dumps(release)
            con.execute(
                """
                INSERT OR REPLACE INTO raw_releases
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                [
                    repo,
                    release_id,
                    updated_at,
                    fetched_at,
                    str(file_path),
                    payload,
                ],
            )
    for (repo, endpoint), latest_updated_at in latest_timestamps.items():
        update_load_state(con, repo, endpoint, latest_updated_at)

    con.close()
    (raw_dir / "_LOADED").touch()

# DBT BUILD TASK

@task(log_prints=True)
def run_dbt():
    logger = task_logger("dbt")
    project_dir = Path(__file__).resolve().parent

    # Install dbt package dependencies
    deps = subprocess.run(
        ["dbt", "deps"],
        cwd=project_dir,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT
    )
    logger.info(deps.stdout)
    if deps.returncode:
        raise subprocess.CalledProcessError(deps.returncode, ["dbt", "deps"])

    # Build dbt models and run tests
    result = subprocess.run(
        ["dbt", "build"],
        cwd=project_dir,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT
    )
    logger.info(result.stdout)
    if result.returncode:
        raise subprocess.CalledProcessError(result.returncode, ["dbt", "build"])

# TESTING AND VALIDATION

@task(log_prints=True)
def validate_data():
    logger = task_logger("validate")
    con = duckdb.connect(str(db_path), read_only=True)

    try:
        print("\nStarting data validation...")
        raw_tables = {
            "commits": "raw_commits",
            "pulls": "raw_pull_requests",
            "reviews": "raw_pr_reviews",
            "releases": "raw_releases"
        }
        for endpoint, table in raw_tables.items():
            json_records = set()
            files = list((raw_dir).glob(f"*/{endpoint}/*.json"))
            for file in files:
                page = read_json_file(file)
                repo = page["repo"]
                for record in page["data"]:
                    if endpoint == "commits":
                        record_id = record["sha"]
                    elif endpoint == "pulls":
                        record_id = record["number"]
                    else:
                        record_id = record["id"]
                    json_records.add((repo, str(record_id)))
            database_records = set(
                con.execute(f"SELECT repo, id FROM {table}").fetchall()
            )
            missing_records = json_records - database_records
            if missing_records:
                raise ValueError(
                    f"{endpoint}: {len(missing_records)} landed records "
                    "are missing from the raw table."
                )
            print(
                f"{endpoint}: PASS | "
                f"{len(json_records)} landed records verified."
            )
            logger.info(f"{endpoint}: PASS | {len(json_records)} landed records verified.")
        
        staging_tables = {
            "raw_commits": "stg_commits",
            "raw_pull_requests": "stg_pull_requests",
            "raw_pr_reviews": "stg_pr_reviews",
            "raw_releases": "stg_releases"
        }

        for raw_table, staging_table in staging_tables.items():
            raw_count = con.execute(
                f"SELECT COUNT(*) FROM {raw_table}"
            ).fetchone()[0]

            staging_count = con.execute(
                f"SELECT COUNT(*) FROM {staging_table}"
            ).fetchone()[0]
            if raw_count != staging_count:
                raise ValueError(
                    f"Row count mismatch: {raw_table} has {raw_count} rows "
                    f"but {staging_table} has {staging_count} rows."
                )

            print(
                f"{raw_table}: {raw_count:,} raw rows | "
                f"{staging_table}: {staging_count:,} staging rows"
            )
            logger.info(f"{raw_table}: {raw_count:,} raw rows | "f"{staging_table}: {staging_count:,} staging rows | PASS")

        # Check that every repo has commits in every complete month
        missing_months = con.execute("""
            SELECT repo, month
            FROM mart_repo_monthly
            WHERE month < date_trunc('month', current_date)
              AND commits = 0
            ORDER BY repo, month
        """).fetchall()

        if missing_months:
            raise ValueError(
                f"Monthly completeness check failed. "
                f"{len(missing_months)} repo-months have no commits: "
                f"{missing_months}"
            )

        print("Monthly completeness: PASS | All repos have commits "
              "in every complete month.")
        logger.info("Monthly completeness: PASS")

        # Identify unusually long PR merge times
        long_merges = con.execute("""
            SELECT repo, number, hours_to_merge
            FROM fct_pull_requests
            WHERE hours_to_merge > 8760
            ORDER BY hours_to_merge DESC
        """).fetchall()

        print("\nPRs taking more than one year to merge:")

        if long_merges:
            for repo, number, hours in long_merges:
                print(
                    f"{repo} | PR #{number} | "
                    f"{hours / 24:.1f} days"
                )
        else:
            print("None found.")

        logger.info(f"Merge outliers (cutoff: 365 days): {long_merges}")

        # Identify unusually high weekly commit counts
        commit_outliers = con.execute("""
            WITH weekly_commits AS (
                SELECT
                    repo,
                    date_trunc('week', committed_at) AS week,
                    COUNT(*) AS commits
                FROM stg_commits
                GROUP BY repo, week
            ),
            commit_stats AS (
                SELECT
                    repo,
                    quantile_cont(commits, 0.25) AS q1,
                    quantile_cont(commits, 0.75) AS q3
                FROM weekly_commits
                GROUP BY repo
            )
            SELECT
                w.repo,
                w.week,
                w.commits,
                s.q3 + 1.5 * (s.q3 - s.q1) AS cutoff
            FROM weekly_commits w
            JOIN commit_stats s ON w.repo = s.repo
            WHERE w.commits > s.q3 + 1.5 * (s.q3 - s.q1)
            ORDER BY w.repo, w.week
        """).fetchall()

        print("\nUnusually high weekly commit counts (IQR method):")
        

        if commit_outliers:
            for repo, week, commits, cutoff in commit_outliers:
                print(
                    f"{repo} | Week of {week.date()} | "
                    f"{commits} commits | Cutoff: {cutoff:.1f}"
                )
        else:
            print("None found.")
        
        logger.info(f"Weekly commit outliers (IQR cutoff): {commit_outliers}")

        # Descriptive statistics by repository
        descriptive_stats = con.execute("""
            SELECT
                p.repo,
                median(p.hours_to_first_review) AS median_review_hours,
                quantile_cont(p.hours_to_first_review, 0.90) AS p90_review_hours,
                median(p.hours_to_merge) AS median_merge_hours,
                quantile_cont(p.hours_to_merge, 0.90) AS p90_merge_hours,
                h.commits_per_week,
                h.releases_per_year
            FROM fct_pull_requests p
            JOIN mart_health_inputs h
                ON p.repo = h.repo
            GROUP BY p.repo, h.commits_per_week, h.releases_per_year
            ORDER BY p.repo
        """).fetchall()

        print("\nDescriptive statistics by repository:")

        for row in descriptive_stats:
            (
                repo,
                median_review,
                p90_review,
                median_merge,
                p90_merge,
                commits_week,
                releases_year
            ) = row

            print(f"\n{repo}")
            print(f"  Median time to first review: {median_review:.1f} hours")
            print(f"  90th percentile time to first review: {p90_review:.1f} hours")
            print(f"  Median time to merge: {median_merge:.1f} hours")
            print(f"  90th percentile time to merge: {p90_merge:.1f} hours")
            print(f"  Commits per week: {commits_week:.2f}")
            print(f"  Releases per year: {releases_year:.2f}")
        
            logger.info(
                    f"{repo} | Median review: {median_review:.1f} hrs | "
                    f"P90 review: {p90_review:.1f} hrs | "
                    f"Median merge: {median_merge:.1f} hrs | "
                    f"P90 merge: {p90_merge:.1f} hrs | "
                    f"Commits/week: {commits_week:.2f} | "
                    f"Releases/year: {releases_year:.2f}"
                )

    finally:
        con.close()

# HEALTH SCORE CALCULATION

@task(log_prints=True)
def calculate_health_scores():
    logger = task_logger("model")


    con = duckdb.connect(str(db_path))

    try:
        metrics = con.execute("""
            SELECT
                repo,
                merge_rate,
                stale_pr_pct,
                pct_reviewed_within_7d,
                median_hours_to_merge,
                first_review_trend
            FROM mart_health_inputs
            ORDER BY repo
        """).fetchall()

        metric_directions = {
            "merge_rate": "higher",
            "stale_pr_pct": "lower",
            "pct_reviewed_within_7d": "higher",
            "median_hours_to_merge": "lower",
            "first_review_trend": "lower"
        }
        metric_values = {
            "merge_rate": [row[1] for row in metrics],
            "stale_pr_pct": [row[2] for row in metrics],
            "pct_reviewed_within_7d": [row[3] for row in metrics],
            "median_hours_to_merge": [row[4] for row in metrics],
            "first_review_trend": [row[5] for row in metrics]
        }
        normalized_scores = {
            row[0]: {} for row in metrics
        }

        for metric, values in metric_values.items():
            min_value = min(values)
            max_value = max(values)

            for index, value in enumerate(values):
                if max_value == min_value:
                    score = 0.5

                elif metric_directions[metric] == "higher":
                    score = (value - min_value) / (max_value - min_value)

                else:
                    score = (max_value - value) / (max_value - min_value)

                repo = metrics[index][0]
                normalized_scores[repo][metric] = score
        
        health_scores = {}

        for repo, scores in normalized_scores.items():

            throughput_score = scores["merge_rate"]

            backlog_score = scores["stale_pr_pct"]

            responsiveness_score = (
                scores["pct_reviewed_within_7d"]
                + scores["median_hours_to_merge"]
                + scores["first_review_trend"]
            ) / 3

            overall_score = sum(scores.values()) / 5

            health_scores[repo] = {
                "throughput": throughput_score,
                "backlog": backlog_score,
                "responsiveness": responsiveness_score,
                "overall": overall_score
            }

        ranked_repos = sorted(
            health_scores.items(),
            key=lambda item: item[1]["overall"],
            reverse=True
        )
        print("\nREPOSITORY HEALTH RANKINGS")
        logger.info("REPOSITORY HEALTH RANKINGS")

        print("-" * 90)
        logger.info("-" * 90)

        header = (
            f"{'Rank':<8}"
            f"{'Repository':<30}"
            f"{'Overall':<12}"
            f"{'Throughput':<12}"
            f"{'Backlog':<12}"
            f"{'Responsiveness':<16}"
        )

        print(header)
        logger.info(header)

        print("-" * 90)
        logger.info("-" * 90)

        for rank, (repo, scores) in enumerate(ranked_repos, start=1):

            line = (
                f"{rank:<8}"
                f"{repo:<30}"
                f"{scores['overall']:<12.3f}"
                f"{scores['throughput']:<12.3f}"
                f"{scores['backlog']:<12.3f}"
                f"{scores['responsiveness']:<16.3f}"
            )

            print(line)
            logger.info(line)
        
        con.execute("""
            CREATE OR REPLACE TABLE repo_health_scores (
                rank INTEGER,
                repo VARCHAR,
                overall_score DOUBLE,
                throughput_score DOUBLE,
                backlog_score DOUBLE,
                responsiveness_score DOUBLE
            )
        """)

        for rank, (repo, scores) in enumerate(ranked_repos, start=1):
            con.execute("""
                INSERT INTO repo_health_scores
                VALUES (?, ?, ?, ?, ?, ?)
            """, [
                rank,
                repo,
                scores["overall"],
                scores["throughput"],
                scores["backlog"],
                scores["responsiveness"]
            ])

    finally:
        con.close()

# VISUALIZATION

@task(log_prints=True)
def plot_dimension_profile():
    logger = task_logger("plot")


    con = duckdb.connect(str(db_path), read_only=True)

    try:
        results = con.execute("""
            SELECT
                rank,
                repo,
                overall_score,
                throughput_score,
                backlog_score,
                responsiveness_score
            FROM repo_health_scores
            ORDER BY rank
        """).fetchall()

    finally:
        con.close()

    dimensions = {
        "Throughput": 3,
        "Backlog": 4,
        "Responsiveness": 5
    }

    fig, axes = plt.subplots(1, 3, figsize=(16, 6))

    labels = [
        f"{rank}. {repo.split('/')[0]} ({overall:.3f})"
        for rank, repo, overall, _, _, _ in results
    ]

    for ax, (dimension, column_index) in zip(axes, dimensions.items()):

        scores = [row[column_index] for row in results]
        colors = [repo_colors[row[1]] for row in results]

        ax.barh(labels, scores, color=colors)

        ax.set_title(dimension)
        ax.set_xlim(0, 1)
        ax.set_xlabel("Normalized score (0–1)")
        ax.invert_yaxis()

    fig.suptitle(
        "Repository Health Dimension Profile",
        fontsize=16
    )

    plt.tight_layout()

    plots_dir = Path("plots")
    plots_dir.mkdir(exist_ok=True)

    fig.savefig(
        plots_dir / "dimension_profile.png",
        dpi=300,
        bbox_inches="tight"
    )

    plt.close(fig)

    logger.info("Saved dimension profile chart.")

# TRENDS OVER TIME PLOT

@task(log_prints=True)
def plot_trends_over_time():
    logger = task_logger("plot")


    con = duckdb.connect(str(db_path), read_only=True)

    try:
        results = con.execute("""
            SELECT
                repo,
                month,
                median_first_review_hours,
                median_merge_hours,
                commits
            FROM mart_repo_monthly
            ORDER BY month, repo
        """).fetchall()

    finally:
        con.close()

    fig, axes = plt.subplots(3, 1, figsize=(14, 12), sharex=True)

    metrics = [
        ("Median First Review Time", 2, "Hours"),
        ("Median Time to Merge", 3, "Hours"),
        ("Monthly Commits", 4, "Number of commits")
    ]

    for ax, (title, column_index, y_label) in zip(axes, metrics):

        for repo in repositories:

            repo_data = [
                row for row in results
                if row[0] == repo
            ]

            months = [row[1] for row in repo_data]
            values = [row[column_index] for row in repo_data]

            ax.plot(
                months,
                values,
                label=repo.split("/")[0],
                color=repo_colors[repo],
                marker="o",
                markersize=3
            )

        ax.set_title(title)
        ax.set_ylabel(y_label)
        ax.grid(True, alpha=0.3)
        ax.legend()
    axes[0].set_yscale("symlog", linthresh=10)
    axes[0].set_ylim(bottom=0)
    axes[-1].set_xlabel("Month")

    fig.suptitle(
        "Repository Trends Over Time",
        fontsize=16
    )

    plt.tight_layout()

    plots_dir = Path("plots")
    plots_dir.mkdir(exist_ok=True)

    fig.savefig(
        plots_dir / "trends_over_time.png",
        dpi=300,
        bbox_inches="tight"
    )

    plt.close(fig)

    logger.info("Saved trends over time chart.")

@task(log_prints=True)
def plot_relationships():
    logger = task_logger("plot")


    con = duckdb.connect(str(db_path), read_only=True)

    try:
        results = con.execute("""
            SELECT
                h.repo,
                (SELECT median(p.hours_to_first_review)
                FROM fct_pull_requests p
                WHERE p.repo = h.repo) AS median_review_hours,
                h.merge_rate,
                AVG(m.active_contributors) AS avg_contributors
            FROM mart_health_inputs h
            JOIN mart_repo_monthly m
                ON h.repo = m.repo
            WHERE m.is_partial_month = FALSE
            GROUP BY h.repo, h.merge_rate
        """).fetchall()

    finally:
        con.close()

    fig, ax = plt.subplots(figsize=(10, 6))

    for repo, review_hours, merge_rate, avg_contributors in results:

        ax.scatter(
            review_hours,
            merge_rate * 100,
            s=avg_contributors * 30,
            color=repo_colors[repo],
            alpha=0.7,
            edgecolors="black",
            label=repo.split("/")[0]
        )
    ax.set_title("Repository Health: Review Time, Merge Rate, and Contributors")
    ax.set_xlabel("Median Time to First Review (hours)")
    ax.set_ylabel("Merge Rate (%)")

    ax.legend(
        title="Repository",
        loc="upper left",
        bbox_to_anchor=(1.02, 1),
        markerscale=0.4
    )
    ax.grid(True, alpha=0.3)

    plt.tight_layout()
    ax.text(
        0.02, 0.02,
        "Bubble area represents average monthly active contributors",
        transform=ax.transAxes,
        fontsize=9
    )
    plots_dir = Path("plots")
    plots_dir.mkdir(exist_ok=True)

    fig.savefig(
        plots_dir / "relationships.png",
        dpi=300,
        bbox_inches="tight"
    )

    plt.close(fig)

    logger.info("Saved relationship plot.")

# GITHUB EXTRACTION PIPELINE

@flow
def github_pipeline():
    global api_requests # Declare api_requests as global to reset it at the start of the pipeline
    with api_lock: # Ensure thread safety when resetting the counter
        api_requests = 0 # Reset the API request counter at the start of the pipeline

    extract_data()
    load_data()
    run_dbt()
    validate_data()
    calculate_health_scores()
    plot_dimension_profile()
    plot_trends_over_time()
    plot_relationships()

    get_run_logger().info(f"Total API requests this run: {api_requests}") # Log the total number of API requests made during this run

# OPTIONAL API COMPARISON (run with: python main.py --compare)

def compare_apis():
    # Compare the same 20 most recently updated PRs, with up to 10 reviews per PR.
    repository = "networkx/networkx"
    sample_size = 20

    def measure_rest():
        starting_requests = api_requests
        started = time.perf_counter()
        response = fetch_data.fn(
            f"{base_url}/{repository}/pulls",
            {"state": "all", "sort": "updated", "direction": "desc", "per_page": sample_size}
        )
        pulls = response.json()
        reviews = 0
        for pr in pulls:
            response = fetch_data.fn(
                f"{base_url}/{repository}/pulls/{pr['number']}/reviews",
                {"per_page": 10}
            )
            reviews += len(response.json())
        return api_requests - starting_requests, time.perf_counter() - started, len(pulls), reviews

    def measure_graphql():
        starting_requests = api_requests
        started = time.perf_counter()
        query = PULL_REQUEST_QUERY.replace("first: 100", f"first: {sample_size}", 1)
        result = fetch_graphql.fn(
            query, {"owner": "networkx", "name": "networkx", "cursor": None}
        )
        pulls = result["repository"]["pullRequests"]["nodes"]
        reviews = sum(len(pr["reviews"]["nodes"]) for pr in pulls)
        return api_requests - starting_requests, time.perf_counter() - started, len(pulls), reviews

    rest = measure_rest()
    graphql = measure_graphql()
    print("\nREST vs GraphQL | networkx/networkx | 20 recent PRs, up to 10 reviews each")
    print("API       HTTP requests    Runtime (s)    PRs    Reviews")
    for label, values in (("REST", rest), ("GraphQL", graphql)):
        requests, seconds, pulls, reviews = values
        print(f"{label:<9} {requests:<16} {seconds:<14.2f} {pulls:<6} {reviews}")
    print("Note: This is a limited 20-PR sample, not a full equivalent-workload benchmark; "
          "REST and GraphQL may return different review counts, and live data can change.\n")

# OPTIONAL PREFECT DEPLOYMENT (run with: python main.py --deploy)

GIT_URL = "https://github.com/HelenBedsole/Data_Project_2.git"
WORK_POOL = "uvasds-k8s-pool"

def deploy_monthly_pipeline():
    github_pipeline.from_source(
        source=GitRepository(
            url=GIT_URL,
            branch="main",
            credentials={"access_token": Secret.load("nnb2pr-pat")},
        ),
        entrypoint="main.py:github_pipeline",
    ).deploy(
        name="nnb2pr-deployment",
        work_pool_name=WORK_POOL,
        schedule=Cron("0 0 28 * *", timezone="America/New_York"),
        job_variables={
            "cpu_request": "2",
            "cpu_limit": "2",
            "memory_request": "2Gi",
            "memory_limit": "4Gi",
        },
    )


# RUN PIPELINE OR OPTIONAL COMMANDS

if __name__ == "__main__":
    if len(sys.argv) == 1:
        github_pipeline()
        print("Raw data folder exists:", raw_dir.exists())
    elif sys.argv[1:] == ["--compare"]:
        compare_apis()
    elif sys.argv[1:] == ["--deploy"]:
        deploy_monthly_pipeline()
    else:
        print("Usage: python main.py [--compare | --deploy]")
        sys.exit(2)