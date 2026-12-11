#!/usr/bin/env bash
# Infrastructure for gm-crime-pipeline (record of what was run; Azure free account).
# Usage: source infra/env.sh && bash infra/setup.sh
# env.sh defines: RG, LOC, ST, ADF, SQLSRV, SQLLOC, SQLDB, DBW
set -euo pipefail

# Resource group + providers
az group create -n "$RG" -l "$LOC" -o table
for p in Microsoft.Storage Microsoft.DataFactory Microsoft.Sql Microsoft.Databricks; do
  az provider register -n "$p"
done

# Data Lake Gen2 (StorageV2 + hierarchical namespace), raw/curated containers
az storage account create -n "$ST" -g "$RG" -l "$LOC" --sku Standard_LRS --kind StorageV2 \
  --hns true --min-tls-version TLS1_2 --allow-blob-public-access false -o table
for c in raw curated; do az storage fs create -n "$c" --account-name "$ST" --auth-mode key; done

# Data Factory with system-assigned managed identity; grant it data access to the lake only
az datafactory create -n "$ADF" -g "$RG" -l "$LOC" -o table
ADF_MI=$(az datafactory show -n "$ADF" -g "$RG" --query identity.principalId -o tsv)
ST_ID=$(az storage account show -n "$ST" -g "$RG" --query id -o tsv)
az role assignment create --assignee-object-id "$ADF_MI" --assignee-principal-type ServicePrincipal \
  --role "Storage Blob Data Contributor" --scope "$ST_ID" -o table

# Azure SQL: Entra-only auth server (SQLLOC: UK regions were closed to new free-trial servers),
# free-offer serverless DB that auto-pauses at the free limit
ME=$(az ad signed-in-user show --query id -o tsv)
UPN=$(az ad signed-in-user show --query userPrincipalName -o tsv)
az sql server create -n "$SQLSRV" -g "$RG" -l "$SQLLOC" --enable-ad-only-auth \
  --external-admin-principal-type User --external-admin-name "$UPN" --external-admin-sid "$ME" -o table
az sql db create -g "$RG" -s "$SQLSRV" -n "$SQLDB" -e GeneralPurpose -f Gen5 -c 2 --compute-model Serverless \
  --use-free-limit --free-limit-exhaustion-behavior AutoPause --backup-storage-redundancy Local -o table
az sql server firewall-rule create -g "$RG" -s "$SQLSRV" -n AllowAzureServices \
  --start-ip-address 0.0.0.0 --end-ip-address 0.0.0.0 -o table
MYIP=$(curl -s https://api.ipify.org)
az sql server firewall-rule create -g "$RG" -s "$SQLSRV" -n MyIP --start-ip-address "$MYIP" --end-ip-address "$MYIP" -o none

# Databricks (Premium; trial SKU not allowed on free-trial subs). Public IP on to avoid a NAT gateway cost.
az databricks workspace create -n "$DBW" -g "$RG" -l "$LOC" --sku premium --enable-no-public-ip false -o table

# Databricks access connector (managed identity) with data access to the lake only.
# Registered in Unity Catalog as credential cred_gmcrime, with external locations loc_raw and loc_curated.
az databricks access-connector create -n ac-gmcrime -g "$RG" -l "$LOC" --identity-type SystemAssigned -o table
AC_MI=$(az databricks access-connector show -n ac-gmcrime -g "$RG" --query identity.principalId -o tsv)
az role assignment create --assignee-object-id "$AC_MI" --assignee-principal-type ServicePrincipal \
  --role "Storage Blob Data Contributor" --scope "$ST_ID" -o table

# Teardown when finished:
# az group delete -n "$RG" --yes --no-wait
