import { createRequire } from "node:module";
import {
  S3Client,
  CreateBucketCommand,
  PutObjectCommand,
  GetObjectCommand,
  HeadObjectCommand,
  ListObjectsV2Command,
  CopyObjectCommand,
  PutObjectTaggingCommand,
  GetObjectTaggingCommand,
  DeleteObjectTaggingCommand,
  CreateMultipartUploadCommand,
  UploadPartCommand,
  CompleteMultipartUploadCommand,
  PutBucketVersioningCommand,
  DeleteObjectCommand,
  ListObjectVersionsCommand,
  DeleteBucketCommand,
} from "@aws-sdk/client-s3";
import { getSignedUrl } from "@aws-sdk/s3-request-presigner";

const require = createRequire(import.meta.url);
const sdkPkg = require("@aws-sdk/client-s3/package.json");
const version = `@aws-sdk/client-s3@${sdkPkg.version} (node ${process.version})`;

const endpoint = process.env.AWANFS_ENDPOINT;
const accessKeyId = process.env.AWANFS_ACCESS_KEY;
const secretAccessKey = process.env.AWANFS_SECRET_KEY;
const region = process.env.AWANFS_REGION || "us-east-1";
const bucket = process.env.AWANFS_BUCKET;

const client = new S3Client({
  endpoint,
  region,
  credentials: { accessKeyId, secretAccessKey },
  forcePathStyle: true,
});

const singlePayload = Buffer.from("hello-awanfs-compat");
const rangePayload = Buffer.from("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ");
const rangeExpected = Buffer.from("ABCDEFGHIJ");
const multipartSize = 20 * 1024 * 1024;

let v1Id = null;
let v2Id = null;

const tasks = [
  ["create_bucket", async () => {
    await client.send(new CreateBucketCommand({ Bucket: bucket }));
  }],
  ["put_single", async () => {
    await client.send(new PutObjectCommand({ Bucket: bucket, Key: "single.txt", Body: singlePayload }));
    const res = await client.send(new GetObjectCommand({ Bucket: bucket, Key: "single.txt" }));
    const got = Buffer.from(await res.Body.transformToByteArray());
    if (!got.equals(singlePayload)) throw new Error("single.txt mismatch");
  }],
  ["put_multipart_20mib", async () => {
    const createRes = await client.send(new CreateMultipartUploadCommand({ Bucket: bucket, Key: "multipart.bin" }));
    const partBuf = Buffer.alloc(5 * 1024 * 1024, "J");
    const parts = [];
    for (let i = 1; i <= 4; i++) {
      const up = await client.send(new UploadPartCommand({
        Bucket: bucket,
        Key: "multipart.bin",
        UploadId: createRes.UploadId,
        PartNumber: i,
        Body: partBuf,
      }));
      parts.push({ PartNumber: i, ETag: up.ETag });
    }
    await client.send(new CompleteMultipartUploadCommand({
      Bucket: bucket,
      Key: "multipart.bin",
      UploadId: createRes.UploadId,
      MultipartUpload: { Parts: parts },
    }));
    const head = await client.send(new HeadObjectCommand({ Bucket: bucket, Key: "multipart.bin" }));
    if (head.ContentLength !== multipartSize) {
      throw new Error(`unexpected ContentLength: ${head.ContentLength}`);
    }
  }],
  ["get_range", async () => {
    const put = await client.send(new PutObjectCommand({ Bucket: bucket, Key: "range.txt", Body: rangePayload }));
    const res = await client.send(new GetObjectCommand({ Bucket: bucket, Key: "range.txt", Range: "bytes=10-19", IfMatch: put.ETag }));
    const got = Buffer.from(await res.Body.transformToByteArray());
    if (!got.equals(rangeExpected)) throw new Error(`range mismatch: ${got.toString()}`);
    let staleOk = false;
    try {
      await client.send(new GetObjectCommand({ Bucket: bucket, Key: "range.txt", Range: "bytes=10-19", IfMatch: "\"00000000000000000000000000000000\"" }));
      staleOk = true;
    } catch (err) {
      const code = err?.name || err?.Code;
      if (code !== "PreconditionFailed" && err?.$metadata?.httpStatusCode !== 412) {
        throw new Error(`expected 412 PreconditionFailed on stale IfMatch, got ${code}/${err?.$metadata?.httpStatusCode}`);
      }
    }
    if (staleOk) throw new Error("stale IfMatch unexpectedly succeeded");
    const preUrl = await getSignedUrl(client, new GetObjectCommand({ Bucket: bucket, Key: "range.txt" }), { expiresIn: 300 });
    const matchResp = await fetch(preUrl, { headers: { Range: "bytes=10-19", "If-Range": put.ETag } });
    const matchBuf = Buffer.from(await matchResp.arrayBuffer());
    if (matchResp.status !== 206 || !matchBuf.equals(rangeExpected)) {
      throw new Error(`matching If-Range expected 206 + range slice, got ${matchResp.status} (${matchBuf.toString()})`);
    }
    const staleResp = await fetch(preUrl, { headers: { Range: "bytes=10-19", "If-Range": "\"00000000000000000000000000000000\"" } });
    const staleBuf = Buffer.from(await staleResp.arrayBuffer());
    if (staleResp.status !== 200 || !staleBuf.equals(rangePayload)) {
      throw new Error(`stale If-Range expected 200 + full payload, got ${staleResp.status} len=${staleBuf.length}`);
    }
  }],
  ["head", async () => {
    const head = await client.send(new HeadObjectCommand({ Bucket: bucket, Key: "range.txt" }));
    if (head.ContentLength !== rangePayload.length) {
      throw new Error(`head ContentLength mismatch: ${head.ContentLength}`);
    }
  }],
  ["list_v2_prefix_delim", async () => {
    for (const k of ["dir/a/1.txt", "dir/a/2.txt", "dir/b/1.txt", "dir/top.txt"]) {
      await client.send(new PutObjectCommand({ Bucket: bucket, Key: k, Body: singlePayload }));
    }
    const res = await client.send(new ListObjectsV2Command({ Bucket: bucket, Prefix: "dir/", Delimiter: "/" }));
    const prefixes = (res.CommonPrefixes || []).map((p) => p.Prefix).sort();
    const keys = (res.Contents || []).map((o) => o.Key);
    if (JSON.stringify(prefixes) !== JSON.stringify(["dir/a/", "dir/b/"]) || JSON.stringify(keys) !== JSON.stringify(["dir/top.txt"])) {
      throw new Error(`unexpected list v2: prefixes=${JSON.stringify(prefixes)} keys=${JSON.stringify(keys)}`);
    }
  }],
  ["copy", async () => {
    await client.send(new CopyObjectCommand({
      Bucket: bucket,
      Key: "copied.txt",
      CopySource: `${bucket}/single.txt`,
    }));
    const res = await client.send(new GetObjectCommand({ Bucket: bucket, Key: "copied.txt" }));
    const got = Buffer.from(await res.Body.transformToByteArray());
    if (!got.equals(singlePayload)) throw new Error("copied mismatch");
  }],
  ["tagging", async () => {
    await client.send(new PutObjectTaggingCommand({
      Bucket: bucket,
      Key: "single.txt",
      Tagging: { TagSet: [{ Key: "a", Value: "1" }, { Key: "b", Value: "2" }] },
    }));
    const got = await client.send(new GetObjectTaggingCommand({ Bucket: bucket, Key: "single.txt" }));
    const map = Object.fromEntries((got.TagSet || []).map((t) => [t.Key, t.Value]));
    if (map.a !== "1" || map.b !== "2" || Object.keys(map).length !== 2) {
      throw new Error(`unexpected tags: ${JSON.stringify(map)}`);
    }
    await client.send(new DeleteObjectTaggingCommand({ Bucket: bucket, Key: "single.txt" }));
  }],
  ["presigned_get", async () => {
    const url = await getSignedUrl(client, new GetObjectCommand({ Bucket: bucket, Key: "single.txt" }), { expiresIn: 300 });
    const resp = await fetch(url);
    const buf = Buffer.from(await resp.arrayBuffer());
    if (resp.status !== 200) {
      throw new Error(`presigned GET HTTP ${resp.status}: ${buf.toString("utf8").slice(0, 200)}`);
    }
    if (!buf.equals(singlePayload)) throw new Error("presigned payload mismatch");
  }],
  ["versioned_delete", async () => {
    await client.send(new PutBucketVersioningCommand({
      Bucket: bucket,
      VersioningConfiguration: { Status: "Enabled" },
    }));
    v1Id = (await client.send(new PutObjectCommand({ Bucket: bucket, Key: "ver.txt", Body: Buffer.from("v1") }))).VersionId;
    v2Id = (await client.send(new PutObjectCommand({ Bucket: bucket, Key: "ver.txt", Body: Buffer.from("v2") }))).VersionId;
    const del = await client.send(new DeleteObjectCommand({ Bucket: bucket, Key: "ver.txt" }));
    if (!del.DeleteMarker) throw new Error("expected DeleteMarker=true");
    let gotDeleted = false;
    try {
      await client.send(new GetObjectCommand({ Bucket: bucket, Key: "ver.txt" }));
      gotDeleted = true;
    } catch (err) {
      const code = err?.name || err?.Code;
      if (code !== "NoSuchKey" && err?.$metadata?.httpStatusCode !== 404) {
        throw new Error(`expected NoSuchKey/404 after delete marker, got ${code}/${err?.$metadata?.httpStatusCode}`);
      }
      gotDeleted = false;
    }
    if (gotDeleted) throw new Error("plain GET after delete marker unexpectedly succeeded");
    const g2 = await client.send(new GetObjectCommand({ Bucket: bucket, Key: "ver.txt", VersionId: v2Id }));
    const b2 = Buffer.from(await g2.Body.transformToByteArray());
    if (!b2.equals(Buffer.from("v2"))) throw new Error("versioned GET v2 mismatch");
    await client.send(new DeleteObjectCommand({ Bucket: bucket, Key: "ver.txt", VersionId: v1Id }));
  }],
  ["delete_bucket", async () => {
    const vers = await client.send(new ListObjectVersionsCommand({ Bucket: bucket }));
    for (const item of [...(vers.Versions || []), ...(vers.DeleteMarkers || [])]) {
      await client.send(new DeleteObjectCommand({ Bucket: bucket, Key: item.Key, VersionId: item.VersionId }));
    }
    await client.send(new DeleteBucketCommand({ Bucket: bucket }));
  }],
];

let failed = 0;
for (const [task, fn] of tasks) {
  try {
    await fn();
    console.log(JSON.stringify({ client: "js-sdk", version, task, ok: true, error: null }));
  } catch (err) {
    failed += 1;
    console.log(JSON.stringify({ client: "js-sdk", version, task, ok: false, error: String(err?.message || err) }));
  }
}
process.exit(failed > 0 ? 1 : 0);
