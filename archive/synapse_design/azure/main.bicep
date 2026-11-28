@description('Globally unique lowercase StorageV2 account name, 3-24 chars.')
@minLength(3)
@maxLength(24)
param storageAccountName string
@description('Globally unique Synapse workspace name.')
param workspaceName string
param location string = resourceGroup().location
param filesystemName string = 'retail'
@description('Synapse SQL administrator login name.')
param sqlAdminLogin string
@secure()
@description('Strong SQL administrator password. Do not commit this value.')
param sqlAdminPassword string
param sparkPoolName string = 'sparkretail'
param sparkNodeSize string = 'Small'
param sparkNodeCount int = 3
param sparkAutoPauseMinutes int = 15
param deployDedicatedSqlPool bool = false
param dedicatedSqlPoolName string = 'retaildw'
param dedicatedSqlSku string = 'DW100c'

resource storage 'Microsoft.Storage/storageAccounts@2023-05-01' = {
  name: storageAccountName
  location: location
  kind: 'StorageV2'
  sku: { name: 'Standard_LRS' }
  properties: {
    isHnsEnabled: true
    minimumTlsVersion: 'TLS1_2'
    allowBlobPublicAccess: false
    supportsHttpsTrafficOnly: true
    accessTier: 'Hot'
  }
}
resource filesystem 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' = {
  name: '${storage.name}/default/${filesystemName}'
  properties: { publicAccess: 'None' }
}
resource workspace 'Microsoft.Synapse/workspaces@2021-06-01' = {
  name: workspaceName
  location: location
  identity: { type: 'SystemAssigned' }
  properties: {
    defaultDataLakeStorage: {
      accountUrl: 'https://${storage.name}.dfs.core.windows.net'
      filesystem: filesystemName
    }
    sqlAdministratorLogin: sqlAdminLogin
    sqlAdministratorLoginPassword: sqlAdminPassword
    managedVirtualNetwork: 'default'
    publicNetworkAccess: 'Enabled'
  }
  dependsOn: [filesystem]
}
resource spark 'Microsoft.Synapse/workspaces/bigDataPools@2021-06-01' = {
  parent: workspace
  name: sparkPoolName
  location: location
  properties: {
    nodeSize: sparkNodeSize
    nodeCount: sparkNodeCount
    sparkVersion: '3.5'
    autoPause: { enabled: true, delayInMinutes: sparkAutoPauseMinutes }
    autoScale: { enabled: false, minNodeCount: sparkNodeCount, maxNodeCount: sparkNodeCount }
    sessionLevelPackagesEnabled: false
  }
}
resource dedicatedPool 'Microsoft.Synapse/workspaces/sqlPools@2021-06-01' = if (deployDedicatedSqlPool) {
  parent: workspace
  name: dedicatedSqlPoolName
  location: location
  sku: { name: dedicatedSqlSku, tier: 'DataWarehouse' }
  properties: { createMode: 'Default' }
}
// Workspace managed identity needs data-plane access to write processed/curated outputs.
resource storageDataContributor 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(filesystem.id, workspace.id, 'StorageBlobDataContributor')
  scope: filesystem
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', 'ba92f5b4-2d11-453d-a403-e96b0029c9fe')
    principalId: workspace.identity.principalId
    principalType: 'ServicePrincipal'
  }
}
output storageAccount string = storage.name
output filesystemName string = filesystemName
output synapseWorkspace string = workspace.name
output synapseWorkspaceIdentityPrincipalId string = workspace.identity.principalId
output sparkPool string = spark.name
output dedicatedSqlPoolDeployed bool = deployDedicatedSqlPool
