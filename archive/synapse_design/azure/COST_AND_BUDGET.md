# Azure student cost guardrails

Before deploying, set a monthly subscription budget in Azure Portal: Cost Management + Billing → Cost Management → Budgets → Add. Scope it to the DEPI resource group or subscription, choose Monthly, set the team-approved amount, and configure email alerts at 50% and 80% actual spend (optionally forecasted spend too). The budget amount and recipients are team-specific and are intentionally not guessed in this repository.

Keep `deployDedicatedSqlPool=false` until the team confirms it is required and affordable. A dedicated SQL pool is provisioned compute; pause it after tests. Spark pool auto-pause is configured in Bicep. Delete the resource group after grading if no longer needed.
