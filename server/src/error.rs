//! awan-storage/server/src/error.rs
//! Standard S3 XML Error Codes, HTTP Status Mappings, and Retryability Matrix
//! Reference: awan-storage/EDGE_CASES_AND_CONTRACTS.md Section 3

use hyper::StatusCode;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum S3ErrorCode {
    AccessDenied,
    AuthorizationHeaderMalformed,
    AuthorizationQueryParametersError,
    BadDigest,
    BucketAlreadyExists,
    BucketAlreadyOwnedByYou,
    BucketNotEmpty,
    ClockGuardFrozen,
    EntityTooLarge,
    EntityTooSmall,
    IncompleteBody,
    InternalError,
    InvalidAccessKeyId,
    InvalidArgument,
    InvalidBucketName,
    InvalidBucketState,
    InvalidDigest,
    InvalidObjectName,
    InvalidPart,
    InvalidPartOrder,
    InvalidRange,
    InvalidRequest,
    InvalidURI,
    KeyTooLongError,
    KmsDisabledException,
    KmsInvalidCiphertextException,
    KmsNotFoundException,
    KmsServiceUnavailableException,
    MalformedChunkHeader,
    MalformedXML,
    MetadataTooLarge,
    MethodNotAllowed,
    MissingContentLength,
    NoSuchBucket,
    NoSuchKey,
    NoSuchLifecycleConfiguration,
    NoSuchNotaryReceipt,
    NoSuchUpload,
    NoSuchVersion,
    NotImplemented,
    PreconditionFailed,
    RequestTimeTooSkewed,
    RequestTimeout,
    ServiceUnavailable,
    SignatureDoesNotMatch,
    SlowDown,
    XAmzContentSHA256Mismatch,
}

impl S3ErrorCode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::AccessDenied => "AccessDenied",
            Self::AuthorizationHeaderMalformed => "AuthorizationHeaderMalformed",
            Self::AuthorizationQueryParametersError => "AuthorizationQueryParametersError",
            Self::BadDigest => "BadDigest",
            Self::BucketAlreadyExists => "BucketAlreadyExists",
            Self::BucketAlreadyOwnedByYou => "BucketAlreadyOwnedByYou",
            Self::BucketNotEmpty => "BucketNotEmpty",
            Self::ClockGuardFrozen => "ClockGuardFrozen",
            Self::EntityTooLarge => "EntityTooLarge",
            Self::EntityTooSmall => "EntityTooSmall",
            Self::IncompleteBody => "IncompleteBody",
            Self::InternalError => "InternalError",
            Self::InvalidAccessKeyId => "InvalidAccessKeyId",
            Self::InvalidArgument => "InvalidArgument",
            Self::InvalidBucketName => "InvalidBucketName",
            Self::InvalidBucketState => "InvalidBucketState",
            Self::InvalidDigest => "InvalidDigest",
            Self::InvalidObjectName => "InvalidObjectName",
            Self::InvalidPart => "InvalidPart",
            Self::InvalidPartOrder => "InvalidPartOrder",
            Self::InvalidRange => "InvalidRange",
            Self::InvalidRequest => "InvalidRequest",
            Self::InvalidURI => "InvalidURI",
            Self::KeyTooLongError => "KeyTooLongError",
            Self::KmsDisabledException => "KMS.DisabledException",
            Self::KmsInvalidCiphertextException => "KMS.InvalidCiphertextException",
            Self::KmsNotFoundException => "KMS.NotFoundException",
            Self::KmsServiceUnavailableException => "KMS.ServiceUnavailableException",
            Self::MalformedChunkHeader => "MalformedChunkHeader",
            Self::MalformedXML => "MalformedXML",
            Self::MetadataTooLarge => "MetadataTooLarge",
            Self::MethodNotAllowed => "MethodNotAllowed",
            Self::MissingContentLength => "MissingContentLength",
            Self::NoSuchBucket => "NoSuchBucket",
            Self::NoSuchKey => "NoSuchKey",
            Self::NoSuchLifecycleConfiguration => "NoSuchLifecycleConfiguration",
            Self::NoSuchNotaryReceipt => "NoSuchNotaryReceipt",
            Self::NoSuchUpload => "NoSuchUpload",
            Self::NoSuchVersion => "NoSuchVersion",
            Self::NotImplemented => "NotImplemented",
            Self::PreconditionFailed => "PreconditionFailed",
            Self::RequestTimeTooSkewed => "RequestTimeTooSkewed",
            Self::RequestTimeout => "RequestTimeout",
            Self::ServiceUnavailable => "ServiceUnavailable",
            Self::SignatureDoesNotMatch => "SignatureDoesNotMatch",
            Self::SlowDown => "SlowDown",
            Self::XAmzContentSHA256Mismatch => "XAmzContentSHA256Mismatch",
        }
    }

    pub fn from_code_str(code: &str) -> Option<Self> {
        match code {
            "AccessDenied" => Some(Self::AccessDenied),
            "AuthorizationHeaderMalformed" => Some(Self::AuthorizationHeaderMalformed),
            "AuthorizationQueryParametersError" => Some(Self::AuthorizationQueryParametersError),
            "BadDigest" => Some(Self::BadDigest),
            "BucketAlreadyExists" => Some(Self::BucketAlreadyExists),
            "BucketAlreadyOwnedByYou" => Some(Self::BucketAlreadyOwnedByYou),
            "BucketNotEmpty" => Some(Self::BucketNotEmpty),
            "ClockGuardFrozen" => Some(Self::ClockGuardFrozen),
            "EntityTooLarge" => Some(Self::EntityTooLarge),
            "EntityTooSmall" => Some(Self::EntityTooSmall),
            "IncompleteBody" => Some(Self::IncompleteBody),
            "InternalError" => Some(Self::InternalError),
            "InvalidAccessKeyId" => Some(Self::InvalidAccessKeyId),
            "InvalidArgument" => Some(Self::InvalidArgument),
            "InvalidBucketName" => Some(Self::InvalidBucketName),
            "InvalidBucketState" => Some(Self::InvalidBucketState),
            "InvalidDigest" => Some(Self::InvalidDigest),
            "InvalidObjectName" => Some(Self::InvalidObjectName),
            "InvalidPart" => Some(Self::InvalidPart),
            "InvalidPartOrder" => Some(Self::InvalidPartOrder),
            "InvalidRange" => Some(Self::InvalidRange),
            "InvalidRequest" => Some(Self::InvalidRequest),
            "InvalidURI" => Some(Self::InvalidURI),
            "KeyTooLongError" => Some(Self::KeyTooLongError),
            "KMS.DisabledException" => Some(Self::KmsDisabledException),
            "KMS.InvalidCiphertextException" => Some(Self::KmsInvalidCiphertextException),
            "KMS.NotFoundException" => Some(Self::KmsNotFoundException),
            "KMS.ServiceUnavailableException" => Some(Self::KmsServiceUnavailableException),
            "MalformedChunkHeader" => Some(Self::MalformedChunkHeader),
            "MalformedXML" => Some(Self::MalformedXML),
            "MetadataTooLarge" => Some(Self::MetadataTooLarge),
            "MethodNotAllowed" => Some(Self::MethodNotAllowed),
            "MissingContentLength" => Some(Self::MissingContentLength),
            "NoSuchBucket" => Some(Self::NoSuchBucket),
            "NoSuchKey" => Some(Self::NoSuchKey),
            "NoSuchLifecycleConfiguration" => Some(Self::NoSuchLifecycleConfiguration),
            "NoSuchNotaryReceipt" => Some(Self::NoSuchNotaryReceipt),
            "NoSuchUpload" => Some(Self::NoSuchUpload),
            "NoSuchVersion" => Some(Self::NoSuchVersion),
            "NotImplemented" => Some(Self::NotImplemented),
            "PreconditionFailed" => Some(Self::PreconditionFailed),
            "RequestTimeTooSkewed" => Some(Self::RequestTimeTooSkewed),
            "RequestTimeout" => Some(Self::RequestTimeout),
            "ServiceUnavailable" => Some(Self::ServiceUnavailable),
            "SignatureDoesNotMatch" => Some(Self::SignatureDoesNotMatch),
            "SlowDown" => Some(Self::SlowDown),
            "XAmzContentSHA256Mismatch" => Some(Self::XAmzContentSHA256Mismatch),
            _ => None,
        }
    }

    pub fn status_code(&self) -> StatusCode {
        match self {
            Self::NoSuchKey
            | Self::NoSuchBucket
            | Self::NoSuchLifecycleConfiguration
            | Self::NoSuchNotaryReceipt
            | Self::NoSuchUpload
            | Self::NoSuchVersion => StatusCode::NOT_FOUND,
            Self::BucketNotEmpty
            | Self::BucketAlreadyExists
            | Self::BucketAlreadyOwnedByYou
            | Self::InvalidBucketState => StatusCode::CONFLICT,
            Self::PreconditionFailed => StatusCode::PRECONDITION_FAILED,
            Self::InvalidRange => StatusCode::RANGE_NOT_SATISFIABLE,
            Self::AccessDenied
            | Self::InvalidAccessKeyId
            | Self::KmsDisabledException
            | Self::KmsInvalidCiphertextException
            | Self::SignatureDoesNotMatch
            | Self::RequestTimeTooSkewed => StatusCode::FORBIDDEN,
            Self::MethodNotAllowed => StatusCode::METHOD_NOT_ALLOWED,
            Self::RequestTimeout => StatusCode::REQUEST_TIMEOUT,
            Self::MissingContentLength => StatusCode::LENGTH_REQUIRED,
            Self::InternalError => StatusCode::INTERNAL_SERVER_ERROR,
            Self::NotImplemented => StatusCode::NOT_IMPLEMENTED,
            Self::SlowDown
            | Self::ServiceUnavailable
            | Self::KmsServiceUnavailableException
            | Self::ClockGuardFrozen => StatusCode::SERVICE_UNAVAILABLE,
            _ => StatusCode::BAD_REQUEST,
        }
    }

    /// Whether S3 clients should treat this error as transient and retry with backoff.
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::SlowDown
                | Self::ServiceUnavailable
                | Self::KmsServiceUnavailableException
                | Self::ClockGuardFrozen
                | Self::InternalError
                | Self::RequestTimeout
        )
    }

    pub fn description(&self) -> &'static str {
        match self {
            Self::AccessDenied => "Access Denied.",
            Self::AuthorizationHeaderMalformed => "The authorization header you provided is invalid.",
            Self::AuthorizationQueryParametersError => "Error parsing the X-Amz-Credential or presigned query parameters.",
            Self::BadDigest => "The Content-MD5 or checksum you specified did not match what we received.",
            Self::BucketAlreadyExists => "The requested bucket name is not available. The bucket namespace is shared by all users of the system. Please select a different name and try again.",
            Self::BucketAlreadyOwnedByYou => "Your previous request to create the named bucket succeeded and you already own it.",
            Self::BucketNotEmpty => "The bucket you tried to delete is not empty.",
            Self::ClockGuardFrozen => "The server clock guard is frozen due to a forward wall-clock jump; notarized WORM COMPLIANCE writes are suspended until the clock recovers.",
            Self::EntityTooLarge => "Your proposed upload exceeds the maximum allowed object size.",
            Self::EntityTooSmall => "Your proposed upload is smaller than the minimum allowed object size.",
            Self::IncompleteBody => "You did not provide the number of bytes specified by the Content-Length HTTP header.",
            Self::InternalError => "We encountered an internal error. Please try again.",
            Self::InvalidAccessKeyId => "The AWS Access Key Id you provided does not exist in our records.",
            Self::InvalidArgument => "Invalid Argument.",
            Self::InvalidBucketName => "The specified bucket is not valid.",
            Self::InvalidBucketState => "The request is not valid with the current state of the bucket.",
            Self::InvalidDigest => "The Content-MD5 you specified is not valid.",
            Self::InvalidObjectName => "The specified object name is not valid.",
            Self::InvalidPart => "One or more of the specified parts could not be found or part ETag did not match.",
            Self::InvalidPartOrder => "The list of parts was not in ascending order.",
            Self::InvalidRange => "The requested range cannot be satisfied.",
            Self::InvalidRequest => "The request is invalid or malformed.",
            Self::InvalidURI => "Couldn't parse the specified URI.",
            Self::KeyTooLongError => "Your key is too long.",
            Self::KmsDisabledException => "The specified KMS key is disabled or revoked.",
            Self::KmsInvalidCiphertextException => "The KMS ciphertext or AAD binding is invalid or belongs to a different provider.",
            Self::KmsNotFoundException => "The specified KMS key was not found.",
            Self::KmsServiceUnavailableException => "The external KMS/HSM provider is temporarily unavailable.",
            Self::MalformedChunkHeader => "The aws-chunked transfer encoding header was malformed.",
            Self::MalformedXML => "The XML you provided was not well-formed or did not validate against our published schema.",
            Self::MetadataTooLarge => "Your metadata headers exceed the maximum allowed metadata size.",
            Self::MethodNotAllowed => "The specified method is not allowed against this resource.",
            Self::MissingContentLength => "You must provide the Content-Length HTTP header.",
            Self::NoSuchBucket => "The specified bucket does not exist.",
            Self::NoSuchKey => "The specified key does not exist.",
            Self::NoSuchLifecycleConfiguration => "The lifecycle configuration does not exist.",
            Self::NoSuchNotaryReceipt => "The specified object does not have a WORM notary receipt.",
            Self::NoSuchUpload => "The specified multipart upload does not exist.",
            Self::NoSuchVersion => "The specified version does not exist.",
            Self::NotImplemented => "A header or sub-resource you provided implies functionality that is not implemented.",
            Self::PreconditionFailed => "At least one of the pre-conditions you specified did not hold.",
            Self::RequestTimeTooSkewed => "The difference between the request time and the server's time is too large.",
            Self::RequestTimeout => "Your socket connection to the server was not read from or written to within the timeout period.",
            Self::ServiceUnavailable => "Please reduce your request rate or retry once storage drives are online.",
            Self::SignatureDoesNotMatch => "The request signature we calculated does not match the signature you provided.",
            Self::SlowDown => "Please reduce your request rate.",
            Self::XAmzContentSHA256Mismatch => "The provided 'x-amz-content-sha256' header does not match what was computed.",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::S3ErrorCode;

    const ALL_VARIANTS: [S3ErrorCode; 47] = [
        S3ErrorCode::AccessDenied,
        S3ErrorCode::AuthorizationHeaderMalformed,
        S3ErrorCode::AuthorizationQueryParametersError,
        S3ErrorCode::BadDigest,
        S3ErrorCode::BucketAlreadyExists,
        S3ErrorCode::BucketAlreadyOwnedByYou,
        S3ErrorCode::BucketNotEmpty,
        S3ErrorCode::ClockGuardFrozen,
        S3ErrorCode::EntityTooLarge,
        S3ErrorCode::EntityTooSmall,
        S3ErrorCode::IncompleteBody,
        S3ErrorCode::InternalError,
        S3ErrorCode::InvalidAccessKeyId,
        S3ErrorCode::InvalidArgument,
        S3ErrorCode::InvalidBucketName,
        S3ErrorCode::InvalidBucketState,
        S3ErrorCode::InvalidDigest,
        S3ErrorCode::InvalidObjectName,
        S3ErrorCode::InvalidPart,
        S3ErrorCode::InvalidPartOrder,
        S3ErrorCode::InvalidRange,
        S3ErrorCode::InvalidRequest,
        S3ErrorCode::InvalidURI,
        S3ErrorCode::KeyTooLongError,
        S3ErrorCode::KmsDisabledException,
        S3ErrorCode::KmsInvalidCiphertextException,
        S3ErrorCode::KmsNotFoundException,
        S3ErrorCode::KmsServiceUnavailableException,
        S3ErrorCode::MalformedChunkHeader,
        S3ErrorCode::MalformedXML,
        S3ErrorCode::MetadataTooLarge,
        S3ErrorCode::MethodNotAllowed,
        S3ErrorCode::MissingContentLength,
        S3ErrorCode::NoSuchBucket,
        S3ErrorCode::NoSuchKey,
        S3ErrorCode::NoSuchLifecycleConfiguration,
        S3ErrorCode::NoSuchNotaryReceipt,
        S3ErrorCode::NoSuchUpload,
        S3ErrorCode::NoSuchVersion,
        S3ErrorCode::NotImplemented,
        S3ErrorCode::PreconditionFailed,
        S3ErrorCode::RequestTimeTooSkewed,
        S3ErrorCode::RequestTimeout,
        S3ErrorCode::ServiceUnavailable,
        S3ErrorCode::SignatureDoesNotMatch,
        S3ErrorCode::SlowDown,
        S3ErrorCode::XAmzContentSHA256Mismatch,
    ];

    #[test]
    fn every_s3_error_code_has_specific_non_empty_description_and_roundtrips() {
        let mut generic = Vec::new();
        for code in ALL_VARIANTS {
            let desc = code.description();
            assert!(
                !desc.trim().is_empty(),
                "{:?} returned an empty description",
                code
            );
            assert_eq!(S3ErrorCode::from_code_str(code.as_str()), Some(code));
            if desc == "An error occurred." {
                generic.push(code.as_str());
            }
        }
        assert!(
            generic.is_empty(),
            "S3ErrorCode variants still returning generic description: {:?}",
            generic
        );
        assert!(S3ErrorCode::SlowDown.is_retryable());
        assert!(S3ErrorCode::ServiceUnavailable.is_retryable());
        assert!(S3ErrorCode::KmsServiceUnavailableException.is_retryable());
        assert!(S3ErrorCode::InternalError.is_retryable());
        assert!(S3ErrorCode::RequestTimeout.is_retryable());
        assert!(!S3ErrorCode::NoSuchKey.is_retryable());
        assert!(!S3ErrorCode::PreconditionFailed.is_retryable());
        assert!(!S3ErrorCode::InvalidRange.is_retryable());
        assert!(!S3ErrorCode::AccessDenied.is_retryable());
        assert!(!S3ErrorCode::KmsDisabledException.is_retryable());
        assert!(!S3ErrorCode::KmsInvalidCiphertextException.is_retryable());
    }
}
