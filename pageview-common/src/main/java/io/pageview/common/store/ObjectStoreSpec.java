package io.pageview.common.store;

import io.pageview.common.Settings;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;

import java.io.Serializable;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;

/**
 * Serialisable description of where output goes. Flink functions carry this and open the store in {@code open()}.
 *
 * <ul>
 *   <li>{@code s3://bucket/optional/prefix/} with optional endpoint override (LocalStack) and path-style access</li>
 *   <li>{@code file:///absolute/dir}</li>
 *   <li>{@code memory://name} for tests</li>
 * </ul>
 */
public record ObjectStoreSpec(String uri, String endpoint, String region, boolean pathStyle) implements Serializable {

    public static ObjectStoreSpec fromSettings(Settings s) {
        return new ObjectStoreSpec(
                s.require("output.uri"),
                s.get("s3.endpoint", null),
                s.get("aws.region", "eu-west-1"),
                s.getBoolean("s3.path.style", false));
    }

    public static ObjectStoreSpec of(String uri) {
        return new ObjectStoreSpec(uri, null, "eu-west-1", false);
    }

    public ObjectStore open() {
        URI u = URI.create(uri);
        switch (u.getScheme()) {
            case "s3": {
                String prefix = u.getPath() == null ? "" : u.getPath().replaceFirst("^/", "");
                if (!prefix.isEmpty() && !prefix.endsWith("/")) {
                    prefix = prefix + "/";
                }
                return new S3ObjectStore(s3Client(), u.getHost(), prefix);
            }
            case "file":
                return new LocalDirObjectStore(Path.of(u));
            case "memory":
                return InMemoryObjectStore.named(u.getHost());
            default:
                throw new IllegalArgumentException("Unsupported output URI " + uri);
        }
    }

    private S3Client s3Client() {
        S3ClientBuilder b = S3Client.builder()
                .region(Region.of(region))
                .credentialsProvider(DefaultCredentialsProvider.builder().build())
                .httpClientBuilder(UrlConnectionHttpClient.builder()
                        .connectionTimeout(Duration.ofSeconds(3))
                        .socketTimeout(Duration.ofSeconds(10)))
                .overrideConfiguration(ClientOverrideConfiguration.builder()
                        .apiCallTimeout(Duration.ofSeconds(30))
                        .apiCallAttemptTimeout(Duration.ofSeconds(10))
                        .build())
                // Whole-object PUTs carry a Content-MD5-free body; only compute checksums when S3 requires them.
                .requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED)
                .responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED)
                .forcePathStyle(pathStyle);
        if (endpoint != null && !endpoint.isBlank()) {
            b.endpointOverride(URI.create(endpoint));
        }
        return b.build();
    }
}
