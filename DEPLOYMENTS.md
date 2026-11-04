# Prefect Deployment

## Deployment Configuration

The GitHub Data Pipeline was deployed to the UVA SDS Prefect server using a private GitHub repository.

- **Deployment name:** `github-pipeline/nnb2pr-deployment`
- **Work pool:** `uvasds-k8s-pool`
- **Schedule:** 28th of each month at midnight Eastern (`America/New_York`)
- **Source repository:** https://github.com/HelenBedsole/Data_Project_2.git
- **Authentication:** Prefect Secret block (`nnb2pr-pat`)

## Deployment Command

I registered the deployment using:

```bash
python main.py --deploy
```

Prefect confirmed the deployment was successfully created:

```text
Successfully created/updated all deployments!

github-pipeline/nnb2pr-deployment | applied
```

## Successful Remote Run

After publishing the deployment, I manually triggered a run through the Prefect UI.

**Flow run:** https://sds-prefect.pods.uvarc.io/runs/flow-run/58089c16-6331-4a27-8fef-5cc22774b50a

**Final status:** Completed

### Selected Run Logs

```text
validate_data-c52
Finished in state Completed()

REPOSITORY HEALTH RANKINGS
Rank  Repository                Overall
1     statsmodels/statsmodels   0.677
2     numpy/numpy               0.622
3     networkx/networkx         0.200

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

## Deployment Notes

The first remote run failed during `dbt build` because the worker did not have the packages listed in `packages.yml` installed. I updated the `run_dbt()` task to execute `dbt deps` before `dbt build`, committed and pushed the change to GitHub, and manually triggered the deployment again.

The second run completed successfully, confirming that the pipeline could execute remotely through the SDS Prefect work pool.