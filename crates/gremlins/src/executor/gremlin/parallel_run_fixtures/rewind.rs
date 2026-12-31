use super::Gremlin;
use gremlins_state::Uri;

impl Gremlin {
    pub(in crate::executor) const REWIND_BINARY_URI: &'static str = "artifact://keep.bin";
    pub(in crate::executor) const REWIND_BINARY_BYTES: &'static [u8] =
        &[0x00, 0xff, 0x80, 0x41, 0x0a];

    pub(in crate::executor) async fn arrange_nonhistorical_binary_rewind(&self) {
        let source = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(source.path(), Self::REWIND_BINARY_BYTES).unwrap();
        crate::executor::gremlin::publish_file(
            self.state.as_ref(),
            &Uri::parse(Self::REWIND_BINARY_URI).unwrap(),
            source.path(),
        )
        .await
        .unwrap();
        crate::executor::gremlin::publish_bytes(
            self.state.as_ref(),
            &Uri::parse("artifact://drop.txt").unwrap(),
            b"unselected",
        )
        .await
        .unwrap();
    }

    pub(in crate::executor) async fn arrange_selected_rewind_source(&self) {
        crate::executor::gremlin::publish_bytes(
            self.state.as_ref(),
            &Uri::parse("artifact://keep.txt").unwrap(),
            b"source",
        )
        .await
        .unwrap();
        crate::executor::gremlin::publish_bytes(
            self.state.as_ref(),
            &Uri::parse("artifact://drop.txt").unwrap(),
            b"source",
        )
        .await
        .unwrap();
        crate::executor::gremlin::publish_bytes(
            self.state.as_ref(),
            &Uri::parse("artifact://inline.bin").unwrap(),
            &[0, 255, 128, 65, 10],
        )
        .await
        .unwrap();
    }

    pub(in crate::executor) async fn assert_rewind_admission_checkpoint(
        &self,
    ) -> (
        impl for<'a> FnOnce(
            &'a Self,
        )
            -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>>,
        impl for<'a> FnOnce(
            &'a Self,
        )
            -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>>,
    ) {
        let baseline = self.state.read_checkpoint().await.unwrap();
        let unchanged = baseline.clone();
        (
            move |worker| {
                Box::pin(async move {
                    assert_eq!(
                        worker.state.read_checkpoint().await.unwrap().bytes(),
                        unchanged.bytes()
                    );
                })
            },
            move |worker| {
                Box::pin(async move {
                    let mut expected = baseline.decode_object().unwrap();
                    expected.insert("parallel_admitted".into(), serde_json::json!(false));
                    expected.insert(
                        "model_stage_prefix".into(),
                        serde_json::json!("outer/group"),
                    );
                    assert_eq!(
                        worker
                            .state
                            .read_checkpoint()
                            .await
                            .unwrap()
                            .decode_object()
                            .unwrap(),
                        expected
                    );
                })
            },
        )
    }

    pub(in crate::executor) async fn assert_rewind_binary_checkout_retained(&self) {
        assert_eq!(
            crate::executor::gremlin::ArtifactReader::new(self.state.as_ref())
                .read_bound_bytes(Self::REWIND_BINARY_URI)
                .await
                .unwrap(),
            Self::REWIND_BINARY_BYTES
        );
    }

    pub(in crate::executor) async fn assert_rewind_inline_successor_retained(&self, id: &str) {
        assert_eq!(
            crate::executor::gremlin::ArtifactReader::new(self.state.as_ref())
                .read_bound_bytes("artifact://inline.bin")
                .await
                .unwrap(),
            [0x00, 0xff, 0x80, 0x41, 0x0a]
        );
        let checkpoint = super::super::strict_checkpoint(self.state.as_ref())
            .await
            .unwrap();
        assert_eq!(super::super::scalar_string(checkpoint.get("id")), id);
    }

    pub(in crate::executor) async fn mutate_selected_rewind_child(&self) {
        crate::executor::gremlin::publish_bytes(
            self.state.as_ref(),
            &Uri::parse("artifact://keep.txt").unwrap(),
            b"changed",
        )
        .await
        .unwrap();
    }
}
