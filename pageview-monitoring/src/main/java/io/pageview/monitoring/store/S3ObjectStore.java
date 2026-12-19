package io.pageview.monitoring.store;

import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.core.sync.ResponseTransformer;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** S3 and LocalStack (path-style endpoint) with {@code If-None-Match: *} and {@code If-Match} PUTs. */
public final class S3ObjectStore implements ObjectStore {

    private static final int PRECONDITION_FAILED = 412;
    private static final int CONDITIONAL_CONFLICT = 409;
    private static final int NOT_FOUND = 404;

    private final S3Client s3;
    private final String bucket;
    private final String basePrefix;

    public S3ObjectStore(S3Client s3, String bucket, String basePrefix) {
        this.s3 = s3;
        this.bucket = bucket;
        this.basePrefix = basePrefix == null ? "" : basePrefix;
    }

    private String full(String key) {
        return basePrefix + key;
    }

    @Override
    public Optional<ObjectInfo> head(String key) {
        try {
            HeadObjectResponse r = s3.headObject(b -> b.bucket(bucket).key(full(key)));
            return Optional.of(new ObjectInfo(r.eTag(), r.metadata()));
        } catch (S3Exception e) {
            rethrowUnlessMissing(e);
            return Optional.empty();
        }
    }

    @Override
    public Optional<StoredObject> get(String key) {
        try {
            ResponseBytes<GetObjectResponse> r = s3.getObjectAsBytes(b -> b.bucket(bucket).key(full(key)));
            GetObjectResponse m = r.response();
            return Optional.of(new StoredObject(new ObjectInfo(m.eTag(), m.metadata()), r.asByteArray()));
        } catch (S3Exception e) {
            rethrowUnlessMissing(e);
            return Optional.empty();
        }
    }

    @Override
    public boolean download(String key, Path target) {
        try {
            s3.getObject(b -> b.bucket(bucket).key(full(key)), ResponseTransformer.toFile(target));
            return true;
        } catch (S3Exception e) {
            rethrowUnlessMissing(e);
            return false;
        }
    }

    private static void rethrowUnlessMissing(S3Exception error) {
        if (error.statusCode() != NOT_FOUND) {
            throw error;
        }
    }

    @Override
    public boolean putIfUnchanged(String key, byte[] body, Map<String, String> metadata, String etag) {
        var request = PutObjectRequest.builder();
        return put(etag == null ? request.ifNoneMatch("*") : request.ifMatch(etag), key, body, metadata);
    }

    @Override
    public void put(String key, byte[] body) {
        put(PutObjectRequest.builder(), key, body, Map.of());
    }

    private boolean put(PutObjectRequest.Builder request, String key, byte[] body, Map<String, String> metadata) {
        try {
            s3.putObject(request.bucket(bucket).key(full(key)).metadata(metadata).contentType("application/json").build(),
                    RequestBody.fromBytes(body));
            return true;
        } catch (S3Exception e) {
            if (e.statusCode() == PRECONDITION_FAILED || e.statusCode() == CONDITIONAL_CONFLICT) {
                return false;
            }
            throw e;
        }
    }

    @Override
    public List<Listed> list(String prefix) {
        return s3.listObjectsV2Paginator(ListObjectsV2Request.builder().bucket(bucket).prefix(full(prefix)).build())
                .contents().stream()
                .map(o -> new Listed(o.key().substring(basePrefix.length()), o.eTag(), o.size(),
                        o.lastModified().toEpochMilli()))
                .sorted(Comparator.comparing(Listed::key))
                .toList();
    }

    @Override
    public void close() {
        s3.close();
    }
}
