use eyre::Result;
use opendal::Operator;
use opendal::layers::{RetryLayer, TimeoutLayer, TracingLayer};
use opendal::services::S3;

#[derive(Debug, Clone)]
pub struct S3Opts {
    pub region: String,
    pub url: String,
    pub bucket: String,
}

/// Build S3 operator.
///
/// # Errors
/// Returns error if failed to build operator.
pub fn build_operator(opts: &S3Opts) -> Result<Operator> {
    build_operator_with_layers(opts, TimeoutLayer::new(), RetryLayer::new())
}

/// Build an S3 operator with a workload-specific timeout and retry policy.
///
/// # Errors
/// Returns an error if the S3 backend cannot be initialized.
pub fn build_operator_with_layers(
    opts: &S3Opts,
    timeout: TimeoutLayer,
    retry: RetryLayer,
) -> Result<Operator> {
    let builder = S3::default()
        .endpoint(&opts.url)
        .region(&opts.region)
        .bucket(&opts.bucket);
    Ok(Operator::new(builder)?
        .layer(timeout)
        .layer(retry)
        .layer(TracingLayer)
        .finish())
}
