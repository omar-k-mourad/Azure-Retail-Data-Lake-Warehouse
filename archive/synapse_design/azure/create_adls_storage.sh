#!/usr/bin/env bash
set -euo pipefail
: "${AZURE_RESOURCE_GROUP:?Set AZURE_RESOURCE_GROUP}"
: "${AZURE_LOCATION:=eastus}"
: "${AZURE_STORAGE_ACCOUNT:?Set AZURE_STORAGE_ACCOUNT (3-24 lowercase letters/numbers)}"
: "${AZURE_STORAGE_CONTAINER:=retail}"

az group create --name "$AZURE_RESOURCE_GROUP" --location "$AZURE_LOCATION"
az storage account create \
  --name "$AZURE_STORAGE_ACCOUNT" \
  --resource-group "$AZURE_RESOURCE_GROUP" \
  --location "$AZURE_LOCATION" \
  --sku Standard_LRS \
  --kind StorageV2 \
  --hierarchical-namespace true \
  --https-only true \
  --min-tls-version TLS1_2
az storage container create \
  --name "$AZURE_STORAGE_CONTAINER" \
  --account-name "$AZURE_STORAGE_ACCOUNT" \
  --auth-mode login
echo "Storage account and container created. Configure managed identity, RBAC/ACL, Synapse and budgets before loading data."
