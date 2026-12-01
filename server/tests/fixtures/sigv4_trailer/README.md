# SigV4 Streaming Payload + Trailer Known Vector (`#550`)

Generated for fixed AWS credentials (`AKIAIOSFODNN7EXAMPLE` / `wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY`), region `us-east-1`, service `s3`, timestamp `20261201T000000Z` (Unix epoch `1796083200`), target `PUT http://127.0.0.1:9000/vec-bkt/hello.txt`, payload `hello trailer vector` (20 bytes), and trailing checksum `x-amz-checksum-crc32:LePrVQ==`.

Cross-checked byte-for-byte against `aws-sigv4 = 1.6.6` (`sign`, `v4::sign_chunk`, `v4::sign_trailer`) by:

```bash
cargo test --locked --manifest-path server/Cargo.toml --test chunk_signature_test known_vector_from_aws_sdk_is_accepted_and_tampering_rejected
```
