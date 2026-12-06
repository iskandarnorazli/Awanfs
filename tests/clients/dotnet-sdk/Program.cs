using System.Net;
using System.Reflection;
using System.Text;
using System.Text.Json;
using Amazon;
using Amazon.S3;
using Amazon.S3.Model;

AWSConfigsS3.UseSignatureVersion4 = true;

string endpoint = Environment.GetEnvironmentVariable("AWANFS_ENDPOINT")!;
string accessKey = Environment.GetEnvironmentVariable("AWANFS_ACCESS_KEY")!;
string secretKey = Environment.GetEnvironmentVariable("AWANFS_SECRET_KEY")!;
string region = Environment.GetEnvironmentVariable("AWANFS_REGION") ?? "us-east-1";
string bucket = Environment.GetEnvironmentVariable("AWANFS_BUCKET")!;

var infoVer = typeof(AmazonS3Client).Assembly
    .GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion
    ?? typeof(AmazonS3Client).Assembly.GetName().Version?.ToString()
    ?? "3.7.410";
string version = $"AWSSDK.S3/{infoVer} (.NET {Environment.Version})";

var config = new AmazonS3Config
{
    ServiceURL = endpoint,
    ForcePathStyle = true,
    AuthenticationRegion = region,
};
using var client = new AmazonS3Client(accessKey, secretKey, config);
using var http = new HttpClient { Timeout = TimeSpan.FromSeconds(30) };

byte[] singlePayload = Encoding.UTF8.GetBytes("hello-awanfs-compat");
byte[] rangePayload = Encoding.UTF8.GetBytes("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ");
byte[] rangeExpected = Encoding.UTF8.GetBytes("ABCDEFGHIJ");
const long multipartSize = 20 * 1024 * 1024;

static async Task<byte[]> ReadAllBytesAsync(Stream stream)
{
    using var ms = new MemoryStream();
    await stream.CopyToAsync(ms);
    return ms.ToArray();
}

void Emit(string task, bool ok, string? error = null)
{
    Console.WriteLine(JsonSerializer.Serialize(new
    {
        client = "dotnet-sdk",
        version,
        task,
        ok,
        error = ok ? null : (error ?? "unknown error")
    }));
}

var tasks = new (string Name, Func<Task> Fn)[]
{
    ("create_bucket", async () =>
    {
        await client.PutBucketAsync(new PutBucketRequest { BucketName = bucket });
    }),
    ("put_single", async () =>
    {
        await client.PutObjectAsync(new PutObjectRequest
        {
            BucketName = bucket,
            Key = "single.txt",
            InputStream = new MemoryStream(singlePayload)
        });
        using var get = await client.GetObjectAsync(bucket, "single.txt");
        byte[] got = await ReadAllBytesAsync(get.ResponseStream);
        if (!got.SequenceEqual(singlePayload)) throw new Exception("single.txt mismatch");
    }),
    ("put_multipart_20mib", async () =>
    {
        var init = await client.InitiateMultipartUploadAsync(new InitiateMultipartUploadRequest
        {
            BucketName = bucket,
            Key = "multipart.bin"
        });
        byte[] partBytes = new byte[5 * 1024 * 1024];
        Array.Fill(partBytes, (byte)'N');
        var tags = new List<PartETag>();
        for (int i = 1; i <= 4; i++)
        {
            var up = await client.UploadPartAsync(new UploadPartRequest
            {
                BucketName = bucket,
                Key = "multipart.bin",
                UploadId = init.UploadId,
                PartNumber = i,
                InputStream = new MemoryStream(partBytes)
            });
            tags.Add(new PartETag(i, up.ETag));
        }
        await client.CompleteMultipartUploadAsync(new CompleteMultipartUploadRequest
        {
            BucketName = bucket,
            Key = "multipart.bin",
            UploadId = init.UploadId,
            PartETags = tags
        });
        var meta = await client.GetObjectMetadataAsync(bucket, "multipart.bin");
        if (meta.ContentLength != multipartSize)
            throw new Exception($"unexpected ContentLength: {meta.ContentLength}");
    }),
    ("get_range", async () =>
    {
        await client.PutObjectAsync(new PutObjectRequest
        {
            BucketName = bucket,
            Key = "range.txt",
            InputStream = new MemoryStream(rangePayload)
        });
        using var get = await client.GetObjectAsync(new GetObjectRequest
        {
            BucketName = bucket,
            Key = "range.txt",
            ByteRange = new ByteRange(10, 19)
        });
        byte[] got = await ReadAllBytesAsync(get.ResponseStream);
        if (!got.SequenceEqual(rangeExpected))
            throw new Exception($"range mismatch: {Encoding.UTF8.GetString(got)}");
    }),
    ("head", async () =>
    {
        var meta = await client.GetObjectMetadataAsync(bucket, "range.txt");
        if (meta.ContentLength != rangePayload.Length)
            throw new Exception($"head ContentLength mismatch: {meta.ContentLength}");
    }),
    ("list_v2_prefix_delim", async () =>
    {
        foreach (var k in new[] { "dir/a/1.txt", "dir/a/2.txt", "dir/b/1.txt", "dir/top.txt" })
        {
            await client.PutObjectAsync(new PutObjectRequest
            {
                BucketName = bucket,
                Key = k,
                InputStream = new MemoryStream(singlePayload)
            });
        }
        var res = await client.ListObjectsV2Async(new ListObjectsV2Request
        {
            BucketName = bucket,
            Prefix = "dir/",
            Delimiter = "/"
        });
        var prefixes = res.CommonPrefixes.OrderBy(x => x).ToArray();
        var keys = res.S3Objects.Select(o => o.Key).ToArray();
        if (!prefixes.SequenceEqual(new[] { "dir/a/", "dir/b/" }) || !keys.SequenceEqual(new[] { "dir/top.txt" }))
            throw new Exception($"unexpected list v2: {string.Join(",", prefixes)} / {string.Join(",", keys)}");
    }),
    ("copy", async () =>
    {
        await client.CopyObjectAsync(new CopyObjectRequest
        {
            SourceBucket = bucket,
            SourceKey = "single.txt",
            DestinationBucket = bucket,
            DestinationKey = "copied.txt"
        });
        using var get = await client.GetObjectAsync(bucket, "copied.txt");
        byte[] got = await ReadAllBytesAsync(get.ResponseStream);
        if (!got.SequenceEqual(singlePayload)) throw new Exception("copied mismatch");
    }),
    ("tagging", async () =>
    {
        await client.PutObjectTaggingAsync(new PutObjectTaggingRequest
        {
            BucketName = bucket,
            Key = "single.txt",
            Tagging = new Tagging
            {
                TagSet = new List<Tag>
                {
                    new Tag { Key = "a", Value = "1" },
                    new Tag { Key = "b", Value = "2" }
                }
            }
        });
        var got = await client.GetObjectTaggingAsync(new GetObjectTaggingRequest
        {
            BucketName = bucket,
            Key = "single.txt"
        });
        var dict = got.Tagging.ToDictionary(t => t.Key, t => t.Value);
        if (dict.Count != 2 || dict["a"] != "1" || dict["b"] != "2")
            throw new Exception("unexpected tags");
        await client.DeleteObjectTaggingAsync(new DeleteObjectTaggingRequest
        {
            BucketName = bucket,
            Key = "single.txt"
        });
    }),
    ("presigned_get", async () =>
    {
        string url = client.GetPreSignedURL(new GetPreSignedUrlRequest
        {
            BucketName = bucket,
            Key = "single.txt",
            Expires = DateTime.UtcNow.AddMinutes(5),
            Protocol = Protocol.HTTP
        });
        using var resp = await http.GetAsync(url);
        byte[] body = await resp.Content.ReadAsByteArrayAsync();
        if (resp.StatusCode != HttpStatusCode.OK)
            throw new Exception($"presigned GET HTTP {(int)resp.StatusCode}");
        if (!body.SequenceEqual(singlePayload))
            throw new Exception("presigned payload mismatch");
    }),
    ("versioned_delete", async () =>
    {
        await client.PutBucketVersioningAsync(new PutBucketVersioningRequest
        {
            BucketName = bucket,
            VersioningConfig = new S3BucketVersioningConfig { Status = VersionStatus.Enabled }
        });
        var p1 = await client.PutObjectAsync(new PutObjectRequest { BucketName = bucket, Key = "ver.txt", ContentBody = "v1" });
        var p2 = await client.PutObjectAsync(new PutObjectRequest { BucketName = bucket, Key = "ver.txt", ContentBody = "v2" });
        var del = await client.DeleteObjectAsync(bucket, "ver.txt");
        if (!string.Equals(del.DeleteMarker, "true", StringComparison.OrdinalIgnoreCase))
            throw new Exception($"expected DeleteMarker=true, got {del.DeleteMarker}");
        bool getFailed = false;
        try
        {
            await client.GetObjectAsync(bucket, "ver.txt");
        }
        catch (AmazonS3Exception ex) when (ex.StatusCode == HttpStatusCode.NotFound)
        {
            getFailed = true;
        }
        if (!getFailed) throw new Exception("plain GET after delete marker unexpectedly succeeded");
        using var g2 = await client.GetObjectAsync(new GetObjectRequest { BucketName = bucket, Key = "ver.txt", VersionId = p2.VersionId });
        byte[] b2 = await ReadAllBytesAsync(g2.ResponseStream);
        if (Encoding.UTF8.GetString(b2) != "v2") throw new Exception("v2 mismatch");
        await client.DeleteObjectAsync(new DeleteObjectRequest { BucketName = bucket, Key = "ver.txt", VersionId = p1.VersionId });
    }),
    ("delete_bucket", async () =>
    {
        var vers = await client.ListVersionsAsync(bucket);
        foreach (var v in vers.Versions)
        {
            await client.DeleteObjectAsync(new DeleteObjectRequest
            {
                BucketName = bucket,
                Key = v.Key,
                VersionId = v.VersionId
            });
        }
        await client.DeleteBucketAsync(bucket);
    }),
};

int failed = 0;
foreach (var (name, fn) in tasks)
{
    try
    {
        await fn();
        Emit(name, true);
    }
    catch (Exception ex)
    {
        failed++;
        Emit(name, false, ex.Message);
    }
}
Environment.Exit(failed > 0 ? 1 : 0);
