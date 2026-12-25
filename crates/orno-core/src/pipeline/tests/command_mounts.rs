//! Command sandboxes checked against an agent's roots.

use super::*;

#[rstest]
#[case::agent(0)]
#[case::child(1)]
#[case::grandchild(2)]
fn u11_command_mounts_respect_roots_at_each_depth(#[case] hops: usize) {
    let temp = tempfile::tempdir().expect("temporary roots");
    let ro = temp.path().join("vendor");
    let nested = ro.join("fixtures");
    let sibling = temp.path().join("vendor-sibling");
    std::fs::create_dir_all(&nested).expect("nested read-only fixture");
    std::fs::create_dir(&sibling).expect("sibling fixture");
    let names = ["root", "middle", "leaf"];
    let mut agents = json!({});
    for level in 0..=hops {
        let tool = names
            .get(level + 1)
            .filter(|_| level < hops)
            .map_or_else(|| "cmd.check".to_owned(), |next| format!("subagent.{next}"));
        agents[names[level]] = agent_with(
            &[&tool],
            json!({"allow_mutations":true,"max_subagent_depth":hops-level}),
        );
    }
    agents["root"]["policy"]["roots"] = json!([temp.path(), {"path":ro,"mode":"ro"}]);

    let plan_for = |sandbox: Option<Value>| {
        let mut value = spec(agents.clone(), json!({}));
        let mut command = json!({
            "argv":["true"],
            "tool":{"description":"Check a fixture.","effect":"mutations"}
        });
        if let Some(sandbox) = sandbox {
            command["sandbox"] = sandbox;
        }
        value["commands"] = json!({"check":command});
        value
    };
    let closed = |mounts: &[&std::path::Path]| json!({"network":false,"rw":mounts});
    for mounts in [&[][..], &[sibling.as_path()][..]] {
        check(plan_for(Some(closed(mounts)))).expect("disjoint mounts are allowed");
    }
    for sandbox in [
        None,
        Some(closed(&[temp.path()])),
        Some(closed(&[&ro])),
        Some(closed(&[&nested])),
    ] {
        let err = rejection(plan_for(sandbox));
        assert!(err.contains("cmd.check") && err.contains("vendor"), "{err}");
    }
}

#[rstest]
#[case::direct(0)]
#[case::transitive(2)]
fn repair_u11_workspace_deferral_keeps_known_overlaps(#[case] hops: usize) {
    let temp = tempfile::tempdir().expect("roots outside the process workspace");
    let root = temp.path().join("read-only");
    std::fs::create_dir(&root).expect("read-only root");
    let cwd = std::env::current_dir().expect("process workspace");
    let names = ["root", "middle", "leaf"];
    let mut agents = json!({});
    for level in 0..=hops {
        let tool = if level == hops {
            "cmd.local".to_owned()
        } else {
            format!("subagent.{}", names[level + 1])
        };
        agents[names[level]] = agent_with(
            &[&tool],
            json!({"max_subagent_depth": hops - level, "allow_mutations": true}),
        );
    }
    agents["root"]["policy"]["roots"] = json!([temp.path(), {"path":root, "mode":"ro"}]);
    let mut plan = spec(agents, json!({}));
    plan["commands"]["local"] = json!({
        "argv": ["unused"],
        "sandbox": {"rw": [&cwd], "network": false},
        "tool": {"description": "Local fixture", "effect": "mutations"}
    });
    check(plan.clone()).expect("the initial mount does not overlap");
    plan["commands"]["local"]["sandbox"]["rw"] = json!([cwd, root]);

    let err = rejection(plan);
    assert!(
        err.contains("cmd.local") && err.contains("overlaps"),
        "{err}"
    );
    assert!(
        err.contains(root.to_str().expect("fixture path is UTF-8")),
        "{err}"
    );
    if hops > 0 {
        assert!(err.contains("leaf") && err.contains("root"), "{err}");
    }
}

#[rstest]
#[case::direct(0)]
#[case::transitive(2)]
fn repair2_a_workspace_cannot_move_a_mount_out_of_the_filesystem_root(#[case] hops: usize) {
    let cwd = std::env::current_dir().expect("a process workspace");
    let filesystem_root = cwd.ancestors().last().expect("the filesystem root");
    let writable = tempfile::tempdir().expect("a writable fixture");
    let names = ["root", "middle", "leaf"];
    let mut agents = json!({});
    for level in 0..=hops {
        let tool = if level == hops {
            "cmd.local".to_owned()
        } else {
            format!("subagent.{}", names[level + 1])
        };
        agents[names[level]] = agent_with(
            &[&tool],
            json!({"max_subagent_depth": hops - level, "allow_mutations": true}),
        );
    }
    agents["root"]["policy"]["roots"] = json!([
        writable.path(), {"path":filesystem_root,"mode":"ro"}
    ]);
    let mut plan = spec(agents, json!({}));
    plan["commands"]["local"] = json!({
        "argv": ["unused"],
        "sandbox": {"rw": [&cwd], "network": false},
        "tool": {"description": "Local fixture", "effect": "mutations"}
    });

    let err = rejection(plan);
    assert!(
        err.contains("cmd.local") && err.contains("overlaps") && err.contains("`root`"),
        "{err}"
    );
    if hops > 0 {
        assert!(err.contains("`leaf`"), "{err}");
    }
}
