package io.pageview.monitoring.store;

import io.pageview.common.Settings;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;

import java.net.URI;
import java.time.Duration;

/**
 * Where the jobs write: {@code s3://} or {@code s3a://bucket/optional/prefix/}, the same URI the Flink jobs use,
 * with an optional endpoint override and path-style access for LocalStack.
 */
public record ObjectStoreSpec(String uri, String endpoint, String region, boolean pathStyle) {

    public static ObjectStoreSpec fromSettings(Settings s) {
        return new ObjectStoreSpec(
                s.require("output.uri"),
                s.get("s3.endpoint", null),
                s.get("aws.region", "eu-west-1"),
                s.getBoolean("s3.path.style", false));
    }

    public ObjectStore open() {
        URI u = URI.create(uri);
        if (!"s3".equals(u.getScheme()) && !"s3a".equals(u.getScheme())) {
            throw new IllegalArgumentException("Unsupported output URI " + uri);
        }
        String prefix = u.getPath() == null ? "" : u.getPath().replaceFirst("^/", "");
        if (!prefix.isEmpty() && !prefix.endsWith("/")) {
            prefix = prefix + "/";
        }
        return new S3ObjectStore(s3Client(), u.getHost(), prefix);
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
                // Only compute checksums when S3 requires them: LocalStack and conditional PUTs stay simple.
                .requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED)
                .responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED)
                .forcePathStyle(pathStyle);
        if (endpoint != null && !endpoint.isBlank()) {
            b.endpointOverride(URI.create(endpoint));
        }
        return b.build();
    }
}
