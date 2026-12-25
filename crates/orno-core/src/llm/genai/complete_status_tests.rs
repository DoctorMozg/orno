use rstest::rstest;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::test_support::{
    is_auth_failed, is_model_not_found, is_unprocessable, openai_error, request_to, transport_for,
};
use crate::error::LlmError;
use crate::llm::LlmTransport;

#[rstest]
#[case::unauthorized_401(401, "bad key", is_auth_failed)]
#[case::forbidden_403(403, "no access", is_auth_failed)]
#[case::model_not_found_404(404, "The model `gpt-5` does not exist", is_model_not_found)]
#[case::unprocessable_422(422, "bad field", is_unprocessable)]
#[tokio::test]
async fn complete_classifies_a_permanent_status_without_retrying(
    #[case] status: u16,
    #[case] message: &str,
    #[case] expected: fn(&LlmError) -> bool,
) {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(status).set_body_json(openai_error(message)))
        .mount(&server)
        .await;

    let err = transport_for("openai")
        .complete(request_to(&server, "openai", "gpt-5"))
        .await
        .expect_err("the provider refuses");

    assert!(expected(&err), "{err:?}");
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}
