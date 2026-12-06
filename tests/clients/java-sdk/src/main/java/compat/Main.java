package compat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;
import software.amazon.awssdk.services.s3.model.CommonPrefix;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompletedMultipartUpload;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CopyObjectRequest;
import software.amazon.awssdk.services.s3.model.CreateBucketRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.DeleteBucketRequest;
import software.amazon.awssdk.services.s3.model.DeleteMarkerEntry;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectResponse;
import software.amazon.awssdk.services.s3.model.DeleteObjectTaggingRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectTaggingRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectVersionsRequest;
import software.amazon.awssdk.services.s3.model.ListObjectVersionsResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.ObjectVersion;
import software.amazon.awssdk.services.s3.model.PutBucketVersioningRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectTaggingRequest;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.model.Tag;
import software.amazon.awssdk.services.s3.model.Tagging;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;
import software.amazon.awssdk.services.s3.model.VersioningConfiguration;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;
import software.amazon.awssdk.services.s3.presigner.model.GetObjectPresignRequest;

public class Main {
    private static String jsonStr(String s) {
        if (s == null) return "null";
        StringBuilder sb = new StringBuilder("\"");
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) sb.append(String.format("\\u%04x", (int) c));
                    else sb.append(c);
                }
            }
        }
        return sb.append('"').toString();
    }

    private static void emit(String version, String task, boolean ok, String error) {
        System.out.println("{\"client\":\"java-sdk\",\"version\":" + jsonStr(version)
                + ",\"task\":" + jsonStr(task)
                + ",\"ok\":" + (ok ? "true" : "false")
                + ",\"error\":" + (ok ? "null" : jsonStr(error)) + "}");
    }

    @FunctionalInterface
    interface TaskFn {
        void run() throws Exception;
    }

    public static void main(String[] args) {
        String endpoint = System.getenv("AWANFS_ENDPOINT");
        String accessKey = System.getenv("AWANFS_ACCESS_KEY");
        String secretKey = System.getenv("AWANFS_SECRET_KEY");
        String regionStr = System.getenv("AWANFS_REGION");
        if (regionStr == null || regionStr.isEmpty()) regionStr = "us-east-1";
        String bucket = System.getenv("AWANFS_BUCKET");

        String sdkVer = S3Client.class.getPackage().getImplementationVersion();
        if (sdkVer == null || sdkVer.isEmpty()) sdkVer = "2.29.51";
        String version = "aws-sdk-java-v2/" + sdkVer + " (java " + System.getProperty("java.version") + ")";

        StaticCredentialsProvider creds = StaticCredentialsProvider.create(
                AwsBasicCredentials.create(accessKey, secretKey));
        Region region = Region.of(regionStr);

        S3Client client = S3Client.builder()
                .endpointOverride(URI.create(endpoint))
                .region(region)
                .credentialsProvider(creds)
                .forcePathStyle(true)
                .build();

        S3Presigner presigner = S3Presigner.builder()
                .endpointOverride(URI.create(endpoint))
                .region(region)
                .credentialsProvider(creds)
                .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
                .build();

        byte[] singlePayload = "hello-awanfs-compat".getBytes(StandardCharsets.UTF_8);
        byte[] rangePayload = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ".getBytes(StandardCharsets.UTF_8);
        byte[] rangeExpected = "ABCDEFGHIJ".getBytes(StandardCharsets.UTF_8);
        int multipartSize = 20 * 1024 * 1024;

        List<Map.Entry<String, TaskFn>> tasks = List.of(
                Map.entry("create_bucket", () -> client.createBucket(CreateBucketRequest.builder().bucket(bucket).build())),
                Map.entry("put_single", () -> {
                    client.putObject(PutObjectRequest.builder().bucket(bucket).key("single.txt").build(),
                            RequestBody.fromBytes(singlePayload));
                    byte[] got = client.getObjectAsBytes(GetObjectRequest.builder().bucket(bucket).key("single.txt").build()).asByteArray();
                    if (!Arrays.equals(got, singlePayload)) throw new RuntimeException("single.txt mismatch");
                }),
                Map.entry("put_multipart_20mib", () -> {
                    String uploadId = client.createMultipartUpload(
                            CreateMultipartUploadRequest.builder().bucket(bucket).key("multipart.bin").build()).uploadId();
                    byte[] part = new byte[5 * 1024 * 1024];
                    Arrays.fill(part, (byte) 'V');
                    List<CompletedPart> parts = new ArrayList<>();
                    for (int i = 1; i <= 4; i++) {
                        UploadPartResponse up = client.uploadPart(
                                UploadPartRequest.builder().bucket(bucket).key("multipart.bin").uploadId(uploadId).partNumber(i).build(),
                                RequestBody.fromBytes(part));
                        parts.add(CompletedPart.builder().partNumber(i).eTag(up.eTag()).build());
                    }
                    client.completeMultipartUpload(CompleteMultipartUploadRequest.builder()
                            .bucket(bucket).key("multipart.bin").uploadId(uploadId)
                            .multipartUpload(CompletedMultipartUpload.builder().parts(parts).build()).build());
                    HeadObjectResponse head = client.headObject(HeadObjectRequest.builder().bucket(bucket).key("multipart.bin").build());
                    if (head.contentLength() != multipartSize) throw new RuntimeException("ContentLength mismatch: " + head.contentLength());
                }),
                Map.entry("get_range", () -> {
                    client.putObject(PutObjectRequest.builder().bucket(bucket).key("range.txt").build(),
                            RequestBody.fromBytes(rangePayload));
                    byte[] got = client.getObjectAsBytes(GetObjectRequest.builder()
                            .bucket(bucket).key("range.txt").range("bytes=10-19").build()).asByteArray();
                    if (!Arrays.equals(got, rangeExpected)) throw new RuntimeException("range mismatch");
                }),
                Map.entry("head", () -> {
                    HeadObjectResponse head = client.headObject(HeadObjectRequest.builder().bucket(bucket).key("range.txt").build());
                    if (head.contentLength() != rangePayload.length) throw new RuntimeException("head mismatch: " + head.contentLength());
                }),
                Map.entry("list_v2_prefix_delim", () -> {
                    for (String k : List.of("dir/a/1.txt", "dir/a/2.txt", "dir/b/1.txt", "dir/top.txt")) {
                        client.putObject(PutObjectRequest.builder().bucket(bucket).key(k).build(), RequestBody.fromBytes(singlePayload));
                    }
                    ListObjectsV2Response res = client.listObjectsV2(ListObjectsV2Request.builder()
                            .bucket(bucket).prefix("dir/").delimiter("/").build());
                    List<String> prefixes = res.commonPrefixes().stream().map(CommonPrefix::prefix).sorted().toList();
                    List<String> keys = res.contents().stream().map(S3Object::key).toList();
                    if (!prefixes.equals(List.of("dir/a/", "dir/b/")) || !keys.equals(List.of("dir/top.txt"))) {
                        throw new RuntimeException("unexpected list v2: " + prefixes + " / " + keys);
                    }
                }),
                Map.entry("copy", () -> {
                    client.copyObject(CopyObjectRequest.builder()
                            .sourceBucket(bucket).sourceKey("single.txt")
                            .destinationBucket(bucket).destinationKey("copied.txt").build());
                    byte[] got = client.getObjectAsBytes(GetObjectRequest.builder().bucket(bucket).key("copied.txt").build()).asByteArray();
                    if (!Arrays.equals(got, singlePayload)) throw new RuntimeException("copied mismatch");
                }),
                Map.entry("tagging", () -> {
                    client.putObjectTagging(PutObjectTaggingRequest.builder().bucket(bucket).key("single.txt")
                            .tagging(Tagging.builder().tagSet(
                                    Tag.builder().key("a").value("1").build(),
                                    Tag.builder().key("b").value("2").build()).build())
                            .build());
                    Map<String, String> tags = new HashMap<>();
                    for (Tag t : client.getObjectTagging(GetObjectTaggingRequest.builder().bucket(bucket).key("single.txt").build()).tagSet()) {
                        tags.put(t.key(), t.value());
                    }
                    if (!tags.equals(Map.of("a", "1", "b", "2"))) throw new RuntimeException("unexpected tags: " + tags);
                    client.deleteObjectTagging(DeleteObjectTaggingRequest.builder().bucket(bucket).key("single.txt").build());
                }),
                Map.entry("presigned_get", () -> {
                    String url = presigner.presignGetObject(GetObjectPresignRequest.builder()
                            .signatureDuration(Duration.ofMinutes(5))
                            .getObjectRequest(GetObjectRequest.builder().bucket(bucket).key("single.txt").build())
                            .build()).url().toString();
                    HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
                    HttpResponse<byte[]> resp = http.send(HttpRequest.newBuilder(URI.create(url)).GET().build(),
                            HttpResponse.BodyHandlers.ofByteArray());
                    if (resp.statusCode() != 200) throw new RuntimeException("presigned GET HTTP " + resp.statusCode());
                    if (!Arrays.equals(resp.body(), singlePayload)) throw new RuntimeException("presigned payload mismatch");
                }),
                Map.entry("versioned_delete", () -> {
                    client.putBucketVersioning(PutBucketVersioningRequest.builder().bucket(bucket)
                            .versioningConfiguration(VersioningConfiguration.builder().status(BucketVersioningStatus.ENABLED).build())
                            .build());
                    String v1 = client.putObject(PutObjectRequest.builder().bucket(bucket).key("ver.txt").build(),
                            RequestBody.fromString("v1")).versionId();
                    String v2 = client.putObject(PutObjectRequest.builder().bucket(bucket).key("ver.txt").build(),
                            RequestBody.fromString("v2")).versionId();
                    DeleteObjectResponse del = client.deleteObject(DeleteObjectRequest.builder().bucket(bucket).key("ver.txt").build());
                    if (!Boolean.TRUE.equals(del.deleteMarker())) throw new RuntimeException("expected deleteMarker=true");
                    boolean failedGet = false;
                    try {
                        client.getObjectAsBytes(GetObjectRequest.builder().bucket(bucket).key("ver.txt").build());
                    } catch (Exception ignored) {
                        failedGet = true;
                    }
                    if (!failedGet) throw new RuntimeException("plain GET after delete marker unexpectedly succeeded");
                    String v2Body = client.getObjectAsBytes(GetObjectRequest.builder().bucket(bucket).key("ver.txt").versionId(v2).build()).asUtf8String();
                    if (!"v2".equals(v2Body)) throw new RuntimeException("v2 mismatch");
                    client.deleteObject(DeleteObjectRequest.builder().bucket(bucket).key("ver.txt").versionId(v1).build());
                }),
                Map.entry("delete_bucket", () -> {
                    ListObjectVersionsResponse vers = client.listObjectVersions(ListObjectVersionsRequest.builder().bucket(bucket).build());
                    for (ObjectVersion ov : vers.versions()) {
                        client.deleteObject(DeleteObjectRequest.builder().bucket(bucket).key(ov.key()).versionId(ov.versionId()).build());
                    }
                    for (DeleteMarkerEntry dm : vers.deleteMarkers()) {
                        client.deleteObject(DeleteObjectRequest.builder().bucket(bucket).key(dm.key()).versionId(dm.versionId()).build());
                    }
                    client.deleteBucket(DeleteBucketRequest.builder().bucket(bucket).build());
                })
        );

        int failed = 0;
        for (var entry : tasks) {
            try {
                entry.getValue().run();
                emit(version, entry.getKey(), true, null);
            } catch (Exception e) {
                failed++;
                emit(version, entry.getKey(), false, e.getMessage() != null ? e.getMessage() : e.toString());
            }
        }
        presigner.close();
        client.close();
        System.exit(failed > 0 ? 1 : 0);
    }
}
