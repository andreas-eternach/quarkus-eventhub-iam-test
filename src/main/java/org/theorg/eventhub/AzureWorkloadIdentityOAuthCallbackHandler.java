package org.theorg.eventhub;

import com.azure.core.credential.AccessToken;
import com.azure.core.credential.TokenRequestContext;
import com.azure.identity.WorkloadIdentityCredential;
import com.azure.identity.WorkloadIdentityCredentialBuilder;
import java.io.IOException;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import javax.security.auth.callback.Callback;
import javax.security.auth.callback.UnsupportedCallbackException;
import javax.security.auth.login.AppConfigurationEntry;
import org.apache.kafka.common.security.auth.AuthenticateCallbackHandler;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerTokenCallback;

public class AzureWorkloadIdentityOAuthCallbackHandler implements AuthenticateCallbackHandler {

    private static final String DEFAULT_SCOPE = "https://eventhubs.azure.net/.default";

    private WorkloadIdentityCredential credential;
    private String scope;

    @Override
    public void configure(Map<String, ?> configs, String saslMechanism, List<AppConfigurationEntry> jaasConfigEntries) {
        String clientId = required(configs, "azure.client.id", "managed identity client id");
        String tokenFile = optional(configs, "azure.federated.token.file", "AZURE_FEDERATED_TOKEN_FILE");
        String tenantId = optional(configs, "azure.tenant.id", "AZURE_TENANT_ID");
        this.scope = optional(configs, "azure.scope", null);

        if (tokenFile == null || tokenFile.isBlank()) {
            throw new IllegalArgumentException("Missing federated token file. Use --federated-token-file or AZURE_FEDERATED_TOKEN_FILE");
        }
        if (tenantId == null || tenantId.isBlank()) {
            throw new IllegalArgumentException("Missing tenant id. Use --tenant-id or AZURE_TENANT_ID");
        }
        if (scope == null || scope.isBlank()) {
            scope = DEFAULT_SCOPE;
        }

        this.credential = new WorkloadIdentityCredentialBuilder()
                .clientId(clientId)
                .tokenFilePath(tokenFile)
                .tenantId(tenantId)
                .build();
    }

    @Override
    public void handle(Callback[] callbacks) throws IOException, UnsupportedCallbackException {
        for (Callback callback : callbacks) {
            if (!(callback instanceof OAuthBearerTokenCallback oauthCallback)) {
                throw new UnsupportedCallbackException(callback, "Unsupported callback type");
            }

            AccessToken token = credential.getTokenSync(new TokenRequestContext().addScopes(scope));
            if (token == null) {
                throw new IOException("Token acquisition returned null");
            }

            oauthCallback.token(new SimpleOAuthBearerToken(token.getToken(), token.getExpiresAt(), scope));
        }
    }

    @Override
    public void close() {
        // no-op
    }

    private static String required(Map<String, ?> configs, String key, String label) {
        Object value = configs.get(key);
        if (value == null || value.toString().isBlank()) {
            throw new IllegalArgumentException("Missing " + label + " in Kafka config key '" + key + "'");
        }
        return value.toString();
    }

    private static String optional(Map<String, ?> configs, String key, String envVarName) {
        Object value = configs.get(key);
        if (value != null && !value.toString().isBlank()) {
            return value.toString();
        }

        if (envVarName == null) {
            return null;
        }

        String envValue = System.getenv(envVarName);
        return envValue == null || envValue.isBlank() ? null : envValue;
    }

    private static final class SimpleOAuthBearerToken implements org.apache.kafka.common.security.oauthbearer.OAuthBearerToken {

        private final String value;
        private final long lifetimeMs;
        private final Long startTimeMs;
        private final java.util.Set<String> scopes;

        private SimpleOAuthBearerToken(String value, OffsetDateTime expiresAt, String scope) {
            this.value = value;
            this.lifetimeMs = expiresAt.toInstant().toEpochMilli();
            this.startTimeMs = System.currentTimeMillis();
            this.scopes = java.util.Set.of(scope);
        }

        @Override
        public String value() {
            return value;
        }

        @Override
        public java.util.Set<String> scope() {
            return scopes;
        }

        @Override
        public long lifetimeMs() {
            return lifetimeMs;
        }

        @Override
        public String principalName() {
            return "managed-identity";
        }

        @Override
        public Long startTimeMs() {
            return startTimeMs;
        }
    }
}
