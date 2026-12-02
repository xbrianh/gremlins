use gremlins_magic_bus::{Bus, CorrId, DispatchEvent, SubscriberRegistration};

#[derive(Clone, Debug, PartialEq)]
struct PromptRequest {
    id: String,
    json: String,
}

#[tokio::test]
async fn run_scoped_prompt_request_is_delivered_live() {
    let bus = Bus::new();
    let corr_id = CorrId::new().with_run("prompt-run");
    let (_subscriber, mut rx) = bus
        .subscribe(SubscriberRegistration::lossless(corr_id.clone()))
        .unwrap();

    bus.emit(DispatchEvent::new(
        corr_id.clone(),
        PromptRequest {
            id: "prompt-run".into(),
            json: "{\"prompt\":\"hello\"}".into(),
        },
    ));

    let event = rx.try_recv().expect("expected live prompt request");
    assert_eq!(event.corr_id(), &corr_id);
    assert_eq!(
        event.kind(),
        &PromptRequest {
            id: "prompt-run".into(),
            json: "{\"prompt\":\"hello\"}".into(),
        }
    );
}
