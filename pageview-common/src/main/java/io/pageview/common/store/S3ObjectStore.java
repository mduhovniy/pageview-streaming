package io.pageview.common.store;

import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * S3 implementation using whole-object PUTs with {@code If-None-Match: *} and {@code If-Match}.
 * Works against AWS S3 and LocalStack (path-style endpoint).
 */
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
            return Optional.of(new ObjectInfo(r.eTag(), r.metadata(), r.contentLength()));
        } catch (NoSuchKeyException e) {
            return Optional.empty();
        } catch (S3Exception e) {
            if (e.statusCode() == NOT_FOUND) {
                return Optional.empty();
            }
            throw e;
        }
    }

    @Override
    public Optional<StoredObject> get(String key) {
        try {
            ResponseBytes<GetObjectResponse> r = s3.getObjectAsBytes(b -> b.bucket(bucket).key(full(key)));
            GetObjectResponse m = r.response();
            return Optional.of(new StoredObject(new ObjectInfo(m.eTag(), m.metadata(), m.contentLength()), r.asByteArray()));
        } catch (NoSuchKeyException e) {
            return Optional.empty();
        } catch (S3Exception e) {
            if (e.statusCode() == NOT_FOUND) {
                return Optional.empty();
            }
            throw e;
        }
    }

    @Override
    public boolean createIfAbsent(String key, byte[] body, Map<String, String> metadata) {
        return put(PutObjectRequest.builder().ifNoneMatch("*"), key, body, metadata);
    }

    @Override
    public boolean replaceIfMatch(String key, byte[] body, Map<String, String> metadata, String etag) {
        return put(PutObjectRequest.builder().ifMatch(etag), key, body, metadata);
    }

    private boolean put(PutObjectRequest.Builder request, String key, byte[] body, Map<String, String> metadata) {
        try {
            s3.putObject(request.bucket(bucket).key(full(key)).metadata(metadata)
                            .contentType("application/x-ndjson").build(),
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
    public List<String> list(String prefix) {
        return s3.listObjectsV2Paginator(ListObjectsV2Request.builder().bucket(bucket).prefix(full(prefix)).build())
                .contents().stream()
                .map(S3Object::key)
                .map(k -> k.substring(basePrefix.length()))
                .sorted()
                .toList();
    }

    @Override
    public void close() {
        s3.close();
    }
}
