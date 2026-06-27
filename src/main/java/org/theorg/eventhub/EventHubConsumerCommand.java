package org.theorg.eventhub;

import io.quarkus.picocli.runtime.annotations.TopCommand;
import jakarta.enterprise.context.ApplicationScoped;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsResult;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

@TopCommand
@Command(
        name = "eventhub-mi-consumer",
        mixinStandardHelpOptions = true,
        description = "Reads messages from Azure Event Hubs (Kafka endpoint) using managed identity workload identity")
@ApplicationScoped
public class EventHubConsumerCommand implements java.util.concurrent.Callable<Integer> {

    @Option(names = "--event-hub-name", required = true, description = "Name of the Event Hub (Kafka topic)")
    String eventHubName;

    @Option(names = "--eventhub-namespace", required = true, description = "Event Hub namespace without DNS suffix")
    String eventHubNamespace;

    @Option(names = "--consumer-group-id", required = true, description = "Consumer group id")
    String consumerGroupId;

    @Option(names = "--managed-identity-client-id", required = true, description = "Client id of the managed identity")
    String managedIdentityClientId;

    @Option(names = "--max-messages", required = true, description = "Number of messages to read before exiting")
    int maxMessages;

    @Option(names = "--federated-token-file", description = "Path to federated token file; defaults to AZURE_FEDERATED_TOKEN_FILE")
    String federatedTokenFile;

    @Option(names = "--tenant-id", description = "Microsoft Entra tenant id; defaults to AZURE_TENANT_ID")
    String tenantId;

    @Option(names = "--poll-timeout-ms", defaultValue = "5000", description = "Poll timeout in ms")
    long pollTimeoutMs;

    @Option(names = "--auto-offset-reset", defaultValue = "earliest", description = "Kafka auto.offset.reset policy: earliest|latest")
    String autoOffsetReset;

    @Override
    public Integer call() {
        validateArgs();

        Properties consumerProps = buildConsumerProperties();

        try {
            ensureConsumerGroupExists(consumerProps);
            consumeMessages(consumerProps);
            return 0;
        } catch (Exception ex) {
            System.err.println("ERROR: " + ex.getMessage());
            return 1;
        }
    }

    private void validateArgs() {
        if (maxMessages <= 0) {
            throw new IllegalArgumentException("--max-messages must be > 0");
        }
        if (pollTimeoutMs <= 0) {
            throw new IllegalArgumentException("--poll-timeout-ms must be > 0");
        }
        if (eventHubNamespace.contains("servicebus.windows.net")) {
            throw new IllegalArgumentException("--eventhub-namespace must be namespace only, not full host");
        }
    }

    private Properties buildConsumerProperties() {
        String bootstrap = eventHubNamespace + ".servicebus.windows.net:9093";

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, consumerGroupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, autoOffsetReset);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        props.put("security.protocol", "SASL_SSL");
        props.put("sasl.mechanism", "OAUTHBEARER");
        props.put("sasl.jaas.config", "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required;");
        props.put("sasl.login.callback.handler.class", AzureWorkloadIdentityOAuthCallbackHandler.class.getName());

        props.put("azure.client.id", managedIdentityClientId);
        props.put("azure.scope", "https://eventhubs.azure.net/.default");
        if (federatedTokenFile != null && !federatedTokenFile.isBlank()) {
            props.put("azure.federated.token.file", federatedTokenFile);
        }
        if (tenantId != null && !tenantId.isBlank()) {
            props.put("azure.tenant.id", tenantId);
        }

        return props;
    }

    private void ensureConsumerGroupExists(Properties props) throws Exception {
        Properties adminProps = new Properties();
        adminProps.putAll(props);

        boolean knownBefore = isConsumerGroupKnown(adminProps, consumerGroupId);
        if (knownBefore) {
            return;
        }

        materializeConsumerGroup(props);

        boolean knownAfter = isConsumerGroupKnown(adminProps, consumerGroupId);
        if (!knownAfter) {
            throw new IllegalStateException("Consumer group could not be confirmed after materialization attempt: " + consumerGroupId
                    + ". Verify RBAC (Azure Event Hubs Data Receiver) and namespace/event hub permissions.");
        }
    }

    private boolean isConsumerGroupKnown(Properties adminProps, String groupId) throws Exception {
        try (AdminClient admin = AdminClient.create(adminProps)) {
            DescribeConsumerGroupsResult result = admin.describeConsumerGroups(Collections.singletonList(groupId));
            result.all().get();
            return true;
        } catch (ExecutionException ex) {
            if (ex.getCause() instanceof GroupIdNotFoundException) {
                return false;
            }
            throw ex;
        }
    }

    private void materializeConsumerGroup(Properties props) {
        System.out.println("Consumer group not found. Attempting best-effort materialization: " + consumerGroupId);

        try (Consumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(eventHubName));
            long deadline = System.currentTimeMillis() + Duration.ofSeconds(30).toMillis();

            while (consumer.assignment().isEmpty() && System.currentTimeMillis() < deadline) {
                consumer.poll(Duration.ofSeconds(1));
            }

            consumer.commitSync();
        }
    }

    private void consumeMessages(Properties props) {
        int received = 0;

        try (Consumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(eventHubName));
            while (received < maxMessages) {
                ConsumerRecords<byte[], byte[]> records = consumer.poll(Duration.ofMillis(pollTimeoutMs));
                for (ConsumerRecord<byte[], byte[]> record : records) {
                    received++;
                    logRecord(record, received);
                    if (received >= maxMessages) {
                        break;
                    }
                }
                if (!records.isEmpty()) {
                    consumer.commitSync();
                }
            }
        }

        System.out.println("Completed. Consumed " + received + " message(s).");
    }

    private static void logRecord(ConsumerRecord<byte[], byte[]> record, int index) {
        String keyText = renderBytes(record.key());
        String payloadText = renderBytes(record.value());

        System.out.println("--- message " + index + " ---");
        System.out.println("topic=" + record.topic());
        System.out.println("partition=" + record.partition());
        System.out.println("offset=" + record.offset());
        System.out.println("timestamp=" + record.timestamp());
        System.out.println("key=" + keyText);
        System.out.println("payload=" + payloadText);
    }

    private static String renderBytes(byte[] bytes) {
        if (bytes == null) {
            return "<null>";
        }

        String utf8 = new String(bytes, StandardCharsets.UTF_8);
        if (isReadableText(utf8)) {
            return utf8;
        }
        return "base64:" + Base64.getEncoder().encodeToString(bytes);
    }

    private static boolean isReadableText(String value) {
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            if (Character.isISOControl(ch) && !Character.isWhitespace(ch)) {
                return false;
            }
        }
        return true;
    }
}
