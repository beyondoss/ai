//! `openapi` routes. Not built yet: every operation answers `501 not_implemented`.

use super::{ApiError, Call, Op};
use crate::http::Resp;

pub(crate) async fn serve(_call: Call, _op: Op) -> Resp {
    ApiError::not_implemented().into_resp()
}
