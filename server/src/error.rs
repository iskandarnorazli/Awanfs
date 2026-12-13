//! awan-storage/server/src/error.rs
//! Standard S3 XML Error Codes & HTTP Status Mappings (22 Codes)
//! Reference: awan-storage/EDGE_CASES_AND_CONTRACTS.md Section 3

use hyper::StatusCode;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum S3ErrorCode {
    AccessDenied,
    BucketAlreadyExists,
    BucketAlreadyOwnedByYou,
    BucketNotEmpty,
    EntityTooSmall,
    IncompleteBody,
    InternalError,
    InvalidArgument,
    InvalidBucketName,
    InvalidDigest,
    InvalidObjectName,
    InvalidPart,
    InvalidPartOrder,
    InvalidRange,
    KeyTooLongError,
    MalformedXML,
    MethodNotAllowed,
    NoSuchBucket,
    NoSuchKey,
    NoSuchLifecycleConfiguration,
    NoSuchUpload,
    PreconditionFailed,
    RequestTimeTooSkewed,
    SignatureDoesNotMatch,
}

impl S3ErrorCode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::AccessDenied => "AccessDenied",
            Self::BucketAlreadyExists => "BucketAlreadyExists",
            Self::BucketAlreadyOwnedByYou => "BucketAlreadyOwnedByYou",
            Self::BucketNotEmpty => "BucketNotEmpty",
            Self::EntityTooSmall => "EntityTooSmall",
            Self::IncompleteBody => "IncompleteBody",
            Self::InternalError => "InternalError",
            Self::InvalidArgument => "InvalidArgument",
            Self::InvalidBucketName => "InvalidBucketName",
            Self::InvalidDigest => "InvalidDigest",
            Self::InvalidObjectName => "InvalidObjectName",
            Self::InvalidPart => "InvalidPart",
            Self::InvalidPartOrder => "InvalidPartOrder",
            Self::InvalidRange => "InvalidRange",
            Self::KeyTooLongError => "KeyTooLongError",
            Self::MalformedXML => "MalformedXML",
            Self::MethodNotAllowed => "MethodNotAllowed",
            Self::NoSuchBucket => "NoSuchBucket",
            Self::NoSuchKey => "NoSuchKey",
            Self::NoSuchLifecycleConfiguration => "NoSuchLifecycleConfiguration",
            Self::NoSuchUpload => "NoSuchUpload",
            Self::PreconditionFailed => "PreconditionFailed",
            Self::RequestTimeTooSkewed => "RequestTimeTooSkewed",
            Self::SignatureDoesNotMatch => "SignatureDoesNotMatch",
        }
    }

    pub fn status_code(&self) -> StatusCode {
        match self {
            Self::NoSuchKey | Self::NoSuchBucket | Self::NoSuchLifecycleConfiguration | Self::NoSuchUpload => {
                StatusCode::NOT_FOUND
            }
            Self::BucketNotEmpty | Self::BucketAlreadyExists | Self::BucketAlreadyOwnedByYou => {
                StatusCode::CONFLICT
            }
            Self::PreconditionFailed => StatusCode::PRECONDITION_FAILED,
            Self::InvalidRange => StatusCode::RANGE_NOT_SATISFIABLE,
            Self::AccessDenied | Self::SignatureDoesNotMatch | Self::RequestTimeTooSkewed => {
                StatusCode::FORBIDDEN
            }
            Self::MethodNotAllowed => StatusCode::METHOD_NOT_ALLOWED,
            Self::InternalError => StatusCode::INTERNAL_SERVER_ERROR,
            _ => StatusCode::BAD_REQUEST,
        }
    }

    pub fn description(&self) -> &'static str {
        match self {
            Self::AccessDenied => "Access Denied.",
            Self::BucketAlreadyExists => "The requested bucket name is not available. The bucket namespace is shared by all users of the system. Please select a different name and try again.",
            Self::BucketAlreadyOwnedByYou => "Your previous request to create the named bucket succeeded and you already own it.",
            Self::BucketNotEmpty => "The bucket you tried to delete is not empty.",
            Self::EntityTooSmall => "Your proposed upload is smaller than the minimum allowed object size.",
            Self::IncompleteBody => "You did not provide the number of bytes specified by the Content-Length HTTP header.",
            Self::InternalError => "We encountered an internal error. Please try again.",
            Self::InvalidArgument => "Invalid Argument.",
            Self::InvalidBucketName => "The specified bucket is not valid.",
            Self::InvalidDigest => "The Content-MD5 you specified is not valid.",
            Self::InvalidObjectName => "The specified object name is not valid.",
            Self::InvalidPart => "One or more of the specified parts could not be found or part ETag did not match.",
            Self::InvalidPartOrder => "The list of parts was not in ascending order.",
            Self::InvalidRange => "The requested range cannot be satisfied.",
            Self::KeyTooLongError => "Your key is too long.",
            Self::MalformedXML => "The XML you provided was not well-formed or did not validate against our published schema.",
            Self::MethodNotAllowed => "The specified method is not allowed against this resource.",
            Self::NoSuchBucket => "The specified bucket does not exist.",
            Self::NoSuchKey => "The specified key does not exist.",
            Self::NoSuchLifecycleConfiguration => "The lifecycle configuration does not exist.",
            Self::NoSuchUpload => "The specified multipart upload does not exist.",
            Self::PreconditionFailed => "At least one of the pre-conditions you specified did not hold.",
            Self::RequestTimeTooSkewed => "The difference between the request time and the server's time is too large.",
            Self::SignatureDoesNotMatch => "The request signature we calculated does not match the signature you provided.",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::S3ErrorCode;

    const ALL_VARIANTS: [S3ErrorCode; 24] = [
        S3ErrorCode::AccessDenied,
        S3ErrorCode::BucketAlreadyExists,
        S3ErrorCode::BucketAlreadyOwnedByYou,
        S3ErrorCode::BucketNotEmpty,
        S3ErrorCode::EntityTooSmall,
        S3ErrorCode::IncompleteBody,
        S3ErrorCode::InternalError,
        S3ErrorCode::InvalidArgument,
        S3ErrorCode::InvalidBucketName,
        S3ErrorCode::InvalidDigest,
        S3ErrorCode::InvalidObjectName,
        S3ErrorCode::InvalidPart,
        S3ErrorCode::InvalidPartOrder,
        S3ErrorCode::InvalidRange,
        S3ErrorCode::KeyTooLongError,
        S3ErrorCode::MalformedXML,
        S3ErrorCode::MethodNotAllowed,
        S3ErrorCode::NoSuchBucket,
        S3ErrorCode::NoSuchKey,
        S3ErrorCode::NoSuchLifecycleConfiguration,
        S3ErrorCode::NoSuchUpload,
        S3ErrorCode::PreconditionFailed,
        S3ErrorCode::RequestTimeTooSkewed,
        S3ErrorCode::SignatureDoesNotMatch,
    ];

    #[test]
    fn every_s3_error_code_has_specific_non_empty_description() {
        let mut generic = Vec::new();
        for code in ALL_VARIANTS {
            let desc = code.description();
            assert!(
                !desc.trim().is_empty(),
                "{:?} returned an empty description",
                code
            );
            if desc == "An error occurred." {
                generic.push(code.as_str());
            }
        }
        assert!(
            generic.is_empty(),
            "S3ErrorCode variants still returning generic description: {:?}",
            generic
        );
    }
}
