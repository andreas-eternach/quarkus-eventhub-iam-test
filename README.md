# eventhub-mi-consumer

Quarkus command line application that reads messages from Azure Event Hubs via the Kafka protocol.

Features:
- runtime CLI parameters for event hub namespace, event hub name, consumer group id, and managed identity client id
- managed identity authentication via federated token file (AKS workload identity)
- best-effort consumer group materialization if missing
- finite consumption mode (read N messages and exit)
- Helm chart for AKS job deployment

## Build

```powershell
./mvnw.cmd -DskipTests package
```

Run help:

```powershell
java -jar .\target\quarkus-app\quarkus-run.jar --help
```

## Local Run Example

```powershell
java -jar .\target\quarkus-app\quarkus-run.jar ^
	--event-hub-name myhub ^
	--eventhub-namespace my-namespace ^
	--consumer-group-id my-group ^
	--managed-identity-client-id 00000000-0000-0000-0000-000000000000 ^
	--tenant-id 11111111-1111-1111-1111-111111111111 ^
	--federated-token-file C:\var\run\secrets\azure\tokens\azure-identity-token ^
	--max-messages 10
```

Required parameters:
- `--event-hub-name`
- `--eventhub-namespace`
- `--consumer-group-id`
- `--managed-identity-client-id`
- `--max-messages`

Optional parameters:
- `--tenant-id` (fallback: `AZURE_TENANT_ID`)
- `--federated-token-file` (fallback: `AZURE_FEDERATED_TOKEN_FILE`)
- `--poll-timeout-ms` (default: `5000`)
- `--auto-offset-reset` (default: `earliest`)

## Output Format

For each consumed record, the app prints:
- topic
- partition
- offset
- timestamp
- key
- payload

If bytes are not readable UTF-8 text, key/payload are rendered as Base64.

## Container Image

The project includes `quarkus-container-image-jib`.

Example:

```powershell
./mvnw.cmd -DskipTests package -Dquarkus.container-image.build=true -Dquarkus.container-image.image=<registry>/eventhub-mi-consumer:latest
```

## Helm Deployment (AKS)

Chart location:
- `deploy/helm/eventhub-mi-consumer`

Install example:

```powershell
helm upgrade --install eventhub-consumer .\deploy\helm\eventhub-mi-consumer ^
	--set image.repository=<registry>/eventhub-mi-consumer ^
	--set image.tag=latest ^
	--set consumer.eventHubName=myhub ^
	--set consumer.eventHubNamespace=my-namespace ^
	--set consumer.consumerGroupId=my-group ^
	--set consumer.maxMessages=25 ^
	--set workloadIdentity.clientId=00000000-0000-0000-0000-000000000000 ^
	--set workloadIdentity.tenantId=11111111-1111-1111-1111-111111111111
```

Notes:
- The chart deploys a Kubernetes Job, which matches finite N-message consumption.
- ServiceAccount annotation `azure.workload.identity/client-id` is set from `workloadIdentity.clientId`.
- Ensure Azure Workload Identity webhook and AKS OIDC issuer are enabled in the cluster.

## Required Azure RBAC

The managed identity must have at least receive permissions on Event Hubs resources:
- `Azure Event Hubs Data Receiver`

If consumer group materialization cannot be confirmed, the app exits non-zero with a clear error.
