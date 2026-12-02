use gremlins_magic_bus::{Bus, CorrId, DispatchEvent, EventKind, SubscriberRegistration};

#[tokio::test]
async fn run_scoped_prompt_request_is_delivered_live() {
    let bus = Bus::new();
    let corr_id = CorrId::new().with_run("prompt-run");
    let (_, mut rx) = bus
        .subscribe(SubscriberRegistration::lossless(corr_id.clone()))
        .unwrap();

    bus.emit(DispatchEvent::new(
        corr_id.clone(),
        EventKind::PromptRequest {
            id: "prompt-run".into(),
            json: "{\"prompt\":\"hello\"}".into(),
        },
    ));

    let event = rx.try_recv().expect("expected live prompt request");
    assert_eq!(event.corr_id(), &corr_id);
    assert!(matches!(event.kind(), EventKind::PromptRequest { id, json }
        if id == "prompt-run" && json == "{\"prompt\":\"hello\"}"));
}
