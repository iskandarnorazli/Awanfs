//! #626: `deploy/awanfs.example.toml` is loaded by the server's own config parser, and it shows
//! what its comments say.

use s3_server::iam::Iam;

fn example() -> Iam {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../deploy/awanfs.example.toml");
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {}", path.display(), e));
    Iam::parse(&text).unwrap_or_else(|e| panic!("the example config does not parse: {}", e))
}

#[test]
fn example_config_parses() {
    example();
}

#[test]
fn example_config_shows_two_accounts_a_reader_and_a_compressed_bucket() {
    let iam = example();
    assert_eq!(iam.len(), 3);

    let alice = iam.user_by_name("alice").expect("alice");
    let reports = iam.user_by_name("reports").expect("reports");
    let bob = iam.user_by_name("bob").expect("bob");
    assert_eq!(alice.account, "team-a");
    assert_eq!(reports.account, "team-a", "two users share an account");
    assert_ne!(bob.account, alice.account, "a second account");

    // The reader reads and lists its account's bucket, and never writes.
    assert!(iam.allows("AKREPORTSEXAMPLE", "s3:GetObject", "arn:aws:s3:::team-a-data/report.csv"));
    assert!(iam.allows("AKREPORTSEXAMPLE", "s3:ListBucket", "arn:aws:s3:::team-a-data"));
    assert!(!iam.allows("AKREPORTSEXAMPLE", "s3:PutObject", "arn:aws:s3:::team-a-data/report.csv"));
    // Accounts do not reach each other's buckets.
    assert!(!iam.allows("AKBOBEXAMPLE", "s3:GetObject", "arn:aws:s3:::team-a-data/report.csv"));
    assert!(!iam.allows("AKALICEEXAMPLE", "s3:GetObject", "arn:aws:s3:::team-b-logs/today.log"));

    assert!(iam.compresses("team-b-logs"));
    assert!(!iam.compresses("team-a-data"));
}

#[test]
fn example_config_holds_only_placeholder_secrets() {
    let iam = example();
    for name in ["alice", "reports", "bob"] {
        assert!(iam.user_by_name(name).unwrap().secret.starts_with("change-me-"), "{}", name);
    }
}
