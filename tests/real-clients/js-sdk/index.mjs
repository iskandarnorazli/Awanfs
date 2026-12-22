import { createHash } from "node:crypto";
import { createRequire } from "node:module";
import {
  S3Client,
  CreateBucketCommand,
  PutObjectCommand,
  GetObjectCommand,
  CreateMultipartUploadCommand,
  UploadPartCommand,
  CompleteMultipartUploadCommand,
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
  requestChecksumCalculation: "WHEN_REQUIRED",
});

function patternBytes(seed, size) {
  const buf = Buffer.allocUnsafe(size);
  for (let i = 0; i < size; i += 1) {
    buf[i] = (seed * 31 + i * 17 + (i >> 8)) & 0xff;
  }
  return buf;
}

function sha256Hex(buf) {
  return createHash("sha256").update(buf).digest("hex");
}

function sha256B64(buf) {
  return createHash("sha256").update(buf).digest("base64");
}

const steps = [
  ["multipart_checksum_and_range", async () => {
    await client.send(new CreateBucketCommand({ Bucket: bucket }));
    const part1 = patternBytes(61, 5 * 1024 * 1024);
    const part2 = patternBytes(62, 5 * 1024 * 1024);
    const part3 = patternBytes(63, 1 * 1024 * 1024);
    const full = Buffer.concat([part1, part2, part3]);
    const expectedHex = sha256Hex(full);

    const key = "js-sdk/multipart-sha256.bin";
    const createRes = await client.send(
      new CreateMultipartUploadCommand({
        Bucket: bucket,
        Key: key,
        ChecksumAlgorithm: "SHA256",
      })
    );

    const rawParts = [part1, part2, part3];
    const parts = [];
    for (let idx = 0; idx < rawParts.length; idx += 1) {
      const data = rawParts[idx];
      const partNumber = idx + 1;
      const ck = sha256B64(data);
      const up = await client.send(
        new UploadPartCommand({
          Bucket: bucket,
          Key: key,
          UploadId: createRes.UploadId,
          PartNumber: partNumber,
          Body: data,
          ChecksumAlgorithm: "SHA256",
          ChecksumSHA256: ck,
        })
      );
      parts.push({ PartNumber: partNumber, ETag: up.ETag, ChecksumSHA256: ck });
    }

    await client.send(
      new CompleteMultipartUploadCommand({
        Bucket: bucket,
        Key: key,
        UploadId: createRes.UploadId,
        MultipartUpload: { Parts: parts },
      })
    );

    const getRes = await client.send(new GetObjectCommand({ Bucket: bucket, Key: key }));
    const got = Buffer.from(await getRes.Body.transformToByteArray());
    if (sha256Hex(got) !== expectedHex) {
      throw new Error("multipart full-body SHA-256 mismatch");
    }

    const start = 5 * 1024 * 1024 - 16;
    const end = 5 * 1024 * 1024 + 15;
    const rngRes = await client.send(
      new GetObjectCommand({ Bucket: bucket, Key: key, Range: `bytes=${start}-${end}` })
    );
    const rng = Buffer.from(await rngRes.Body.transformToByteArray());
    if (!rng.equals(full.subarray(start, end + 1))) {
      throw new Error("cross-part-boundary range mismatch");
    }
  }],
  ["presigned_put_and_get", async () => {
    const key = "js-sdk/presigned-roundtrip.bin";
    const payload = patternBytes(64, 128 * 1024);

    const putUrl = await getSignedUrl(
      client,
      new PutObjectCommand({ Bucket: bucket, Key: key }),
      { expiresIn: 300 }
    );
    const putResp = await fetch(putUrl, { method: "PUT", body: payload });
    if (putResp.status !== 200 && putResp.status !== 204) {
      const txt = await putResp.text();
      throw new Error(`presigned PUT HTTP ${putResp.status}: ${txt.slice(0, 200)}`);
    }

    const getUrl = await getSignedUrl(
      client,
      new GetObjectCommand({ Bucket: bucket, Key: key }),
      { expiresIn: 300 }
    );
    const getResp = await fetch(getUrl);
    const got = Buffer.from(await getResp.arrayBuffer());
    if (getResp.status !== 200) {
      throw new Error(`presigned GET HTTP ${getResp.status}`);
    }
    if (!got.equals(payload)) {
      throw new Error("presigned PUT/GET payload mismatch");
    }
  }],
  ["checksum_single_and_negative_control", async () => {
    const key = "js-sdk/checksum-single.bin";
    const payload = patternBytes(65, 64 * 1024);
    const ck = sha256B64(payload);

    await client.send(
      new PutObjectCommand({
        Bucket: bucket,
        Key: key,
        Body: payload,
        ChecksumAlgorithm: "SHA256",
        ChecksumSHA256: ck,
      })
    );

    const getRes = await client.send(
      new GetObjectCommand({
        Bucket: bucket,
        Key: key,
        ChecksumMode: "ENABLED",
      })
    );
    const got = Buffer.from(await getRes.Body.transformToByteArray());
    if (getRes.ChecksumSHA256 !== ck) {
      throw new Error(`ChecksumSHA256 mismatch: expected ${ck}, got ${getRes.ChecksumSHA256}`);
    }
    if (!got.equals(payload)) {
      throw new Error("checksum single payload mismatch");
    }

    // Negative control: corrupted SHA-256 checksum must be rejected.
    const badCk = sha256B64(Buffer.from("wrong-content-for-js-negative-control"));
    let accepted = false;
    try {
      await client.send(
        new PutObjectCommand({
          Bucket: bucket,
          Key: "js-sdk/checksum-bad.bin",
          Body: payload,
          ChecksumAlgorithm: "SHA256",
          ChecksumSHA256: badCk,
        })
      );
      accepted = true;
    } catch (err) {
      const code = err?.name || err?.Code;
      const status = err?.$metadata?.httpStatusCode;
      if (status !== 400 || !["BadDigest", "InvalidRequest", "InvalidDigest"].includes(code)) {
        throw new Error(`expected 400 BadDigest for bad checksum, got ${status}/${code}`);
      }
      accepted = false;
    }
    if (accepted) {
      throw new Error("negative control failed: AwanFS accepted a corrupted ChecksumSHA256");
    }
  }],
];

let failed = 0;
for (const [step, fn] of steps) {
  const start = performance.now();
  try {
    await fn();
    const elapsed_s = Math.round(performance.now() - start) / 1000;
    console.log(JSON.stringify({ suite: "js-sdk", version, step, ok: true, elapsed_s, error: null }));
  } catch (err) {
    failed += 1;
    const elapsed_s = Math.round(performance.now() - start) / 1000;
    console.log(
      JSON.stringify({
        suite: "js-sdk",
        version,
        step,
        ok: false,
        elapsed_s,
        error: String(err?.message || err),
      })
    );
  }
}
process.exit(failed > 0 ? 1 : 0);
