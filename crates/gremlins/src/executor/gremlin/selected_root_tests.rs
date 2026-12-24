use super::{confirmed_store, discovery, validate_gremlin_id};
use crate::executor::state::selected_root_fixture::SelectedRootFixture;

#[test]
fn retained_family_rejects_substitution_and_unsafe_configured_root() {
    let id = "worker1234";
    let initial = serde_json::json!({"id": id});
    let fixture = SelectedRootFixture::new(initial.as_object().unwrap());
    let validated = validate_gremlin_id(id).unwrap();
    let (selected, _) = confirmed_store(&validated).unwrap();
    assert_eq!(selected.deletion_candidates().count(), 1);
    let observed = selected.deletion_candidates().next().unwrap().unwrap();

    fixture.substitute_component();
    assert!(observed.remove().is_err());
    fixture.assert_original_checkpoint_survives();
    fixture.restore_component();
    selected
        .deletion_candidates()
        .next()
        .unwrap()
        .unwrap()
        .remove()
        .unwrap();
    fixture.assert_original_removed();

    let fixture = fixture.recreate_and_substitute_root(
        initial.as_object().unwrap(),
        &serde_json::to_vec(&initial).unwrap(),
    );
    drop(
        discovery::fixture_attempt_location(id)
            .into_store()
            .unwrap(),
    );
    fixture.assert_creator_deletion_rejected();
    let ordinary = discovery::fixture_attempt_location(id)
        .into_store()
        .unwrap();
    assert!(ordinary.deletion_candidates().next().unwrap().is_err());
    fixture.assert_both_checkpoints_survive();
    fixture.assert_linked_prefix_does_not_provision_missing_root();
}
