# Development

## Setup

Install [rustup](https://rustup.rs), then:

```bash
cargo install cargo-insta
curl -LsSf https://get.nexte.st/latest/mac | tar zxf - -C ${CARGO_HOME:-~/.cargo}/bin
scripts/init_testdata
```

## Testing and linting

```bash
cargo clippy --workspace --tests --profile=release-unstable --all-features -- --deny warnings
cargo nextest run --all-features --cargo-profile=release-unstable
```

To run either in the Linux sandbox, prefix it with `rwx sandbox exec --`.

Run the full CI pipeline with `rwx run .rwx/ci.yml --wait`. It publishes to
staging and starts a remote queue; use `--target test` for only the test suite.

## Dev queues

[Bigtest](.rwx/bigtest.yml) runs against remote feature-branch queues, called
dev queues, with `-devel` versions such as `1.0.0-15-gd923df5-devel`.

To test manually against one, set `ABQ_CREATE_MANUAL_ACCESS_TOKEN`:

```bash
aws sso login --profile staging
aws ssm get-parameter --name /captain_staging/env/ABQ_CREATE_MANUAL_ACCESS_TOKEN --with-decryption --profile staging
```

- `bin/manage_dev_queue start <version>` starts a dev queue. The version
  defaults to the head commit and must already be published to staging. Only
  one dev queue can run at a time.
- `bin/manage_dev_queue stop` stops it.

Then run the integration tests against it:

```bash
scripts/init_bigtest
node bigtest/benchmark_rspec/bench.js
node bigtest/benchmark_jest/bench.js
```

# Operations

## Releasing a new version

Every push to main releases to the unstable channel. To release on v1:

1. create a new branch
2. bump the version in crates/abq_cli/Cargo.toml
3. run `cargo b` to update lockfiles
4. merge the branch. MERGE BEFORE YOU TAG! (squash commit will leave any pre-merge tag on a branch dangling!)
5. push a signed tag against the merge commit in master, e.g. `git tag v1.2.3 -s -m "version message" && git push --tags`
6. dispatch the release with your new tag as the ref: `rwx dispatch abq-release --ref v1.2.3 --param release-channel=v1`

## SSL Certificates

When TLS is enabled, clients expect a queue with SAN DNS name `abq.rwx` and a
self-signed certificate passed to the client at runtime. To create one:

```bash
openssl \
  req -x509 -newkey rsa:4096 \
  -keyout testdata/certs/server.key -out testdata/certs/server.crt \
  -days 365 -sha256 -nodes \
  -subj '/CN=abq.rwx' \
  -extensions san \
  -config <( \
    echo '[req]'; \
    echo 'distinguished_name=req'; \
    echo '[san]'; \
    echo 'subjectAltName=DNS:abq.rwx' )
```

# New ABQ integrations

Test frameworks integrate with ABQ by implementing the [ABQ native runner
protocol][native_runner_protocol], ideally as a test framework plugin such as
[rspec-abq](https://github.com/rwx-research/rspec-abq).

Test an integration with the tester harness:

```bash
cargo build
target/debug/abq_tester_harness --help
```

[native_runner_protocol]: https://rwx.notion.site/ABQ-Native-Runner-Protocol-0-2-70b3ec70b2f64b84aa3253a558eba16f
