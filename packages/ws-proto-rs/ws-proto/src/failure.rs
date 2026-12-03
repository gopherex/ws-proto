use prost::{Message, Name};

use crate::Status;

/// A failed call: the terminal status and, when its details carry one, the method's own error message.
#[derive(Debug, Clone, PartialEq)]
pub struct Failure<E> {
    pub status: Status,
    pub error: Option<E>,
}

#[derive(Clone, PartialEq, Message)]
struct Any {
    #[prost(string, tag = "1")]
    type_url: String,
    #[prost(bytes = "bytes", tag = "2")]
    value: bytes::Bytes,
}

/// Finds the first `google.protobuf.Any` detail of type `E` in `status` and decodes it.
///
/// A detail of type `E` that does not decode leaves `error` empty: the status still says what happened.
#[must_use]
pub fn decode_failure<E: Message + Name + Default>(status: Status) -> Failure<E> {
    let full_name = E::full_name();
    let error = status.details.iter().find_map(|detail| {
        let any = Any::decode(detail.as_ref()).ok()?;
        let name = any.type_url.rsplit_once('/').map_or(any.type_url.as_str(), |(_, name)| name);
        if name == full_name { E::decode(any.value).ok() } else { None }
    });
    Failure { status, error }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::Code;

    #[derive(Clone, PartialEq, Message)]
    struct Refusal {
        #[prost(string, tag = "1")]
        reason: String,
    }

    impl Name for Refusal {
        const NAME: &'static str = "Refusal";
        const PACKAGE: &'static str = "test.v1";
    }

    fn detail(type_url: &str, value: Vec<u8>) -> Bytes {
        Bytes::from(Any { type_url: type_url.to_owned(), value: Bytes::from(value) }.encode_to_vec())
    }

    #[test]
    fn decodes_the_matching_detail() {
        let refusal = Refusal { reason: "quota".to_owned() };
        let mut status = Status::new(Code::FailedPrecondition, "refused");
        status.details = vec![
            detail("type.googleapis.com/other.v1.Thing", vec![1]),
            detail("type.googleapis.com/test.v1.Refusal", refusal.encode_to_vec()),
        ];
        let failure = decode_failure::<Refusal>(status.clone());
        assert_eq!(failure.error, Some(refusal));
        assert_eq!(failure.status, status);
    }

    #[test]
    fn leaves_error_empty_without_a_match() {
        let mut status = Status::new(Code::Internal, "boom");
        status.details = vec![detail("type.googleapis.com/other.v1.Thing", vec![]), Bytes::from_static(&[0xff])];
        assert_eq!(decode_failure::<Refusal>(status).error, None);
    }
}
