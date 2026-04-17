package com.exposuredataset.s3;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;

import jakarta.annotation.PreDestroy;

import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Best-effort uploader for Hive-style partitioned Parquet datasets on local disk.
 *
 * <p>Spark may create temporary directories while writing; this publisher skips paths containing
 * {@code _temporary} and only uploads {@code *.parquet} files.
 */
@Component
@Slf4j
public class LocalPartitionedParquetS3Publisher {

    private final boolean enabled;

    private final String region;

    private final String bucket;

    private final String defaultKeyPrefix;

    private final S3Client s3;

    private final Set<String> uploadedKeys = ConcurrentHashMap.newKeySet();

    public LocalPartitionedParquetS3Publisher(
            @Value("${app.s3.publish.enabled:false}") boolean enabled,
            @Value("${app.s3.region:}") String region,
            @Value("${app.s3.bucket:}") String bucket,
            @Value("${app.s3.key-prefix:}") String defaultKeyPrefix) {
        this.enabled = enabled;
        this.region = region == null ? "" : region.trim();
        this.bucket = bucket == null ? "" : bucket.trim();
        this.defaultKeyPrefix = normalizeKeyPrefix(defaultKeyPrefix);

        if (!enabled) {
            this.s3 = null;
            return;
        }

        if (this.bucket.isBlank()) {
            throw new IllegalStateException("app.s3.publish.enabled=true but app.s3.bucket is blank");
        }
        if (this.region.isBlank()) {
            throw new IllegalStateException("app.s3.publish.enabled=true but app.s3.region is blank");
        }

        this.s3 = S3Client.builder().region(Region.of(this.region)).build();
        log.info(
                "S3 publish enabled: bucket={}, region={}, defaultKeyPrefix={}",
                this.bucket,
                this.region,
                this.defaultKeyPrefix);
    }

    public void publishDirectory(Path localRoot) {
        publishDirectory(localRoot, null);
    }

    /**
     * @param keyPrefixOverride optional override for the S3 prefix; if blank, falls back to {@code app.s3.key-prefix}.
     */
    public void publishDirectory(Path localRoot, String keyPrefixOverride) {
        if (!enabled) {
            return;
        }
        if (s3 == null) {
            return;
        }
        if (localRoot == null) {
            return;
        }

        Path root = localRoot.toAbsolutePath().normalize();
        if (!Files.isDirectory(root)) {
            log.warn("S3 publish skipped; not a directory: {}", root);
            return;
        }

        String keyPrefix = normalizeKeyPrefix(firstNonBlank(keyPrefixOverride, defaultKeyPrefix));
        if (keyPrefix.isBlank()) {
            throw new IllegalStateException(
                    "S3 publish is enabled but no key prefix is configured. "
                            + "Set app.s3.key-prefix, or app.s3.curated-key-prefix / app.s3.exposure-key-prefix.");
        }

        try {
            Files.walkFileTree(
                    root,
                    new SimpleFileVisitor<>() {
                        @Override
                        public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                            if (!attrs.isRegularFile()) {
                                return FileVisitResult.CONTINUE;
                            }

                            String name = file.getFileName().toString();
                            if (name.startsWith(".") || name.endsWith(".crc")) {
                                return FileVisitResult.CONTINUE;
                            }
                            if (!name.toLowerCase(Locale.ROOT).endsWith(".parquet")) {
                                return FileVisitResult.CONTINUE;
                            }

                            String relative = root.relativize(file.toAbsolutePath().normalize()).toString();
                            if (relative.isBlank()) {
                                return FileVisitResult.CONTINUE;
                            }
                            // Windows paths shouldn't happen here, but keep keys stable just in case.
                            relative = relative.replace('\\', '/');
                            if (relative.contains("/_temporary/")
                                    || relative.startsWith("_temporary/")
                                    || relative.contains("/_temporary")) {
                                return FileVisitResult.CONTINUE;
                            }

                            String key = keyPrefix + relative;
                            if (!uploadedKeys.add(key)) {
                                return FileVisitResult.CONTINUE;
                            }

                            try {
                                PutObjectRequest req =
                                        PutObjectRequest.builder()
                                                .bucket(bucket)
                                                .key(key)
                                                .contentType("application/octet-stream")
                                                .build();
                                s3.putObject(req, RequestBody.fromFile(file.toFile()));
                            } catch (S3Exception e) {
                                uploadedKeys.remove(key);
                                throw e;
                            }

                            return FileVisitResult.CONTINUE;
                        }

                        @Override
                        public FileVisitResult visitFileFailed(Path file, IOException exc) {
                            log.warn("S3 publish: failed visiting file {}: {}", file, exc.toString());
                            return FileVisitResult.CONTINUE;
                        }
                    });
        } catch (IOException e) {
            throw new RuntimeException("S3 publish failed while scanning: " + root, e);
        }
    }

    private static String normalizeKeyPrefix(String keyPrefix) {
        if (keyPrefix == null) {
            return "";
        }
        String p = keyPrefix.trim();
        if (p.isEmpty()) {
            return "";
        }
        if (p.startsWith("/")) {
            p = p.substring(1);
        }
        if (!p.endsWith("/")) {
            p = p + "/";
        }
        return p;
    }

    private static String firstNonBlank(String a, String b) {
        if (a != null && !a.trim().isBlank()) {
            return a.trim();
        }
        return b == null ? "" : b.trim();
    }

    @PreDestroy
    public void close() {
        if (s3 != null) {
            s3.close();
        }
    }
}
